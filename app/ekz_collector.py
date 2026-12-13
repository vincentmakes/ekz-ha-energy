"""
EKZ Energy Data Collector for Home Assistant — v5.3

Modes:
  - daemon:     Run continuously, fetch daily 15-min data + refresh monthly history
  - oneshot:    Fetch once and exit
  - backfill:   Fetch monthly daily data from BACKFILL_FROM to yesterday, then exit
  - login-test: Log in to myEKZ (incl. 2FA), report the result, and exit
"""

import base64
import binascii
import calendar
import json
import logging
import os
import pathlib
import re
import signal
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any
from urllib.parse import urljoin, urlparse
from zoneinfo import ZoneInfo

import paho.mqtt.client as mqtt
import pyotp
import requests
from bs4 import BeautifulSoup

logger = logging.getLogger("ekz_collector")
LOCAL_TZ = ZoneInfo("Europe/Zurich")
# Days after month end before a cached month is considered final
MONTH_SETTLE_DAYS = 3

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

def normalize_totp_secret(raw: str) -> str:
    """Clean up and validate the EKZ_TOTP_SECRET setting.

    Accepts the base32 secret myEKZ reveals behind "can't scan QR code"
    (spaces or dashes between the groups are fine) or a full otpauth:// URI.
    Returns "" when unset. Error messages never contain the secret itself.
    """
    value = (raw or "").strip().strip("\"'").strip()
    if not value:
        return ""

    if value.lower().startswith("otpauth://"):
        try:
            parsed = pyotp.parse_uri(value)
        except Exception:
            raise ValueError("EKZ_TOTP_SECRET is not a valid otpauth:// URI") from None
        if not isinstance(parsed, pyotp.TOTP):
            raise ValueError("EKZ_TOTP_SECRET must be a time-based (totp) otpauth:// URI")
        return value

    secret = re.sub(r"[\s\-_]", "", value).upper().rstrip("=")
    if not re.fullmatch(r"[A-Z2-7]+", secret):
        raise ValueError("EKZ_TOTP_SECRET is not valid base32 — expected only letters A-Z and digits 2-7")
    try:
        decoded = base64.b32decode(secret + "=" * (-len(secret) % 8))
    except binascii.Error:
        raise ValueError("EKZ_TOTP_SECRET is not valid base32 — it looks incomplete, copy it again") from None
    if len(decoded) < 10:  # pyotp refuses secrets under 80 bits at login time
        raise ValueError("EKZ_TOTP_SECRET is too short — it looks incomplete, copy it again")
    return secret


def make_totp(setting: str) -> pyotp.TOTP | None:
    """Build the code generator from a normalized EKZ_TOTP_SECRET (None if unset)."""
    if not setting:
        return None
    if setting.lower().startswith("otpauth://"):
        return pyotp.parse_uri(setting)
    return pyotp.TOTP(setting)


@dataclass(frozen=True)
class Config:
    ekz_username: str
    ekz_password: str
    mqtt_host: str
    ekz_totp_secret: str = field(default="", repr=False)
    ekz_installation_id: str = ""
    mqtt_port: int = 1883
    mqtt_username: str = ""
    mqtt_password: str = ""
    mqtt_topic_prefix: str = "ekz_energy"
    ha_discovery_prefix: str = "homeassistant"
    fetch_days_back: int = 2
    peak_hour_start: int = 7
    peak_hour_end: int = 20
    mode: str = "daemon"
    schedule_hours: float = 4.0
    backfill_from: str = "2025-01-01"
    api_delay_seconds: float = 2.0
    data_dir: str = "/data"
    ha_url: str = ""
    ha_token: str = ""

    @classmethod
    def from_env(cls) -> "Config":
        username = os.environ.get("EKZ_USERNAME", "")
        password = os.environ.get("EKZ_PASSWORD", "")
        mqtt_host = os.environ.get("MQTT_HOST", "")

        if not all([username, password, mqtt_host]):
            missing = [n for n, v in [("EKZ_USERNAME", username), ("EKZ_PASSWORD", password), ("MQTT_HOST", mqtt_host)] if not v]
            raise ValueError(f"Missing required env vars: {', '.join(missing)}")

        return cls(
            ekz_username=username, ekz_password=password, mqtt_host=mqtt_host,
            ekz_totp_secret=normalize_totp_secret(os.environ.get("EKZ_TOTP_SECRET", "")),
            ekz_installation_id=os.environ.get("EKZ_INSTALLATION_ID", ""),
            mqtt_port=int(os.environ.get("MQTT_PORT", "1883")),
            mqtt_username=os.environ.get("MQTT_USERNAME", ""),
            mqtt_password=os.environ.get("MQTT_PASSWORD", ""),
            mqtt_topic_prefix=os.environ.get("MQTT_TOPIC_PREFIX", "ekz_energy"),
            ha_discovery_prefix=os.environ.get("HA_DISCOVERY_PREFIX", "homeassistant"),
            fetch_days_back=int(os.environ.get("FETCH_DAYS_BACK", "2")),
            peak_hour_start=int(os.environ.get("PEAK_HOUR_START", "7")),
            peak_hour_end=int(os.environ.get("PEAK_HOUR_END", "20")),
            mode=os.environ.get("MODE", "daemon"),
            schedule_hours=float(os.environ.get("SCHEDULE_HOURS", "4")),
            backfill_from=os.environ.get("BACKFILL_FROM", "2025-01-01"),
            api_delay_seconds=float(os.environ.get("API_DELAY_SECONDS", "2")),
            ha_url=os.environ.get("HA_URL", ""),
            ha_token=os.environ.get("HA_TOKEN", ""),
            data_dir=os.environ.get("DATA_DIR", "/data"),
        )


# ---------------------------------------------------------------------------
# Data models
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class IntervalReading:
    timestamp: datetime
    kwh: float
    is_peak: bool


@dataclass(frozen=True)
class DailySummary:
    date: str
    total_kwh: float
    peak_kwh: float
    offpeak_kwh: float
    intervals: list[IntervalReading] = field(default_factory=list)


@dataclass
class DailyRecord:
    date: str
    ht_kwh: float
    nt_kwh: float
    total_kwh: float
    status: str  # "VALID", "NOT_AVAILABLE", etc.


# ---------------------------------------------------------------------------
# History cache
# ---------------------------------------------------------------------------

class HistoryCache:
    """Persistent JSON cache for monthly daily consumption data."""

    def __init__(self, data_dir: str) -> None:
        self.path = pathlib.Path(data_dir) / "history.json"
        self.data: dict[str, Any] = {}  # key: "YYYY-MM", value: month data
        self._load()

    def _load(self) -> None:
        if self.path.exists():
            try:
                self.data = json.loads(self.path.read_text(encoding="utf-8"))
                logger.info("Loaded history cache: %d months", len(self.data))
            except (json.JSONDecodeError, OSError) as e:
                logger.warning("Failed to load cache: %s — starting fresh", e)
                self.data = {}
        else:
            logger.info("No history cache found — starting fresh")

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(json.dumps(self.data, indent=2, ensure_ascii=False), encoding="utf-8")
        logger.debug("Saved history cache: %d months", len(self.data))

    def has_complete_month(self, year: int, month: int) -> bool:
        """Check if a past month is cached and complete (won't change)."""
        key = f"{year:04d}-{month:02d}"
        if key not in self.data:
            return False
        now = datetime.now()
        # Current month is never "complete" — always re-fetch
        if year == now.year and month == now.month:
            return False
        m = self.data[key]
        if not m.get("days"):
            return False
        # EKZ publishes daily values with a delay of a day or two, so a month
        # fetched right after it ended has its last days missing or zero.
        # Only treat it as final once it was fetched a few days after month end.
        last_day = calendar.monthrange(year, month)[1]
        settled = datetime(year, month, last_day) + timedelta(days=1 + MONTH_SETTLE_DAYS)
        try:
            fetched_at = datetime.fromisoformat(m.get("fetched_at", ""))
        except ValueError:
            return False
        return fetched_at >= settled

    def patch_days_from_intervals(self, intervals: list["IntervalReading"]) -> int:
        """Fill days that the daily (TAG_METER) series reports as zero/missing
        with totals computed from complete days of 15-min data.

        Returns the number of days patched. Days later published by EKZ in the
        daily series overwrite these values on the next month refresh.
        """
        today = datetime.now().date()
        by_day: dict[Any, list[IntervalReading]] = {}
        for iv in intervals:
            by_day.setdefault(iv.timestamp.date(), []).append(iv)

        patched = 0
        for day, ivs in by_day.items():
            # Only complete past days (last interval of the day present)
            if day >= today or max(iv.timestamp for iv in ivs).strftime("%H:%M") != "23:45":
                continue
            key = f"{day.year:04d}-{day.month:02d}"
            date_str = day.strftime("%Y-%m-%d")
            month_days = self.data.get(key, {}).get("days")
            if month_days is None:
                continue  # month not in cache; backfill handles it
            existing = next((d for d in month_days if d["date"] == date_str), None)
            if existing and existing.get("total_kwh", 0) > 0:
                continue
            ht = round(sum(iv.kwh for iv in ivs if iv.is_peak), 2)
            nt = round(sum(iv.kwh for iv in ivs if not iv.is_peak), 2)
            record = {"date": date_str, "ht_kwh": ht, "nt_kwh": nt, "total_kwh": round(ht + nt, 2), "source": "15min"}
            if existing:
                existing.update(record)
            else:
                month_days.append(record)
                month_days.sort(key=lambda d: d["date"])
            self.set_month(day.year, day.month, month_days)
            patched += 1
            logger.info("Filled %s from 15-min data: %.2f kWh (daily series had no value yet)", date_str, ht + nt)
        return patched

    def get_month(self, year: int, month: int) -> dict[str, Any] | None:
        key = f"{year:04d}-{month:02d}"
        return self.data.get(key)

    def set_month(self, year: int, month: int, days: list[dict[str, Any]]) -> None:
        key = f"{year:04d}-{month:02d}"
        ht_total = sum(d.get("ht_kwh", 0) for d in days)
        nt_total = sum(d.get("nt_kwh", 0) for d in days)
        self.data[key] = {
            "year": year,
            "month": month,
            "days": days,
            "ht_kwh": round(ht_total, 2),
            "nt_kwh": round(nt_total, 2),
            "total_kwh": round(ht_total + nt_total, 2),
            "fetched_at": datetime.now().isoformat(),
        }

    def get_all_daily_records(self) -> list[dict[str, Any]]:
        """Return all daily records sorted by date."""
        records: list[dict[str, Any]] = []
        for key in sorted(self.data.keys()):
            month_data = self.data[key]
            for day in month_data.get("days", []):
                records.append(day)
        return records

    def compute_yearly_totals(self, year: int) -> dict[str, float]:
        ht = 0.0
        nt = 0.0
        for key, month_data in self.data.items():
            if month_data.get("year") == year:
                ht += month_data.get("ht_kwh", 0)
                nt += month_data.get("nt_kwh", 0)
        return {"ht_kwh": round(ht, 2), "nt_kwh": round(nt, 2), "total_kwh": round(ht + nt, 2)}

    def compute_monthly_totals(self, year: int, month: int) -> dict[str, float]:
        key = f"{year:04d}-{month:02d}"
        m = self.data.get(key, {})
        return {
            "ht_kwh": m.get("ht_kwh", 0),
            "nt_kwh": m.get("nt_kwh", 0),
            "total_kwh": m.get("total_kwh", 0),
        }



# ---------------------------------------------------------------------------
# myEKZ API client
# ---------------------------------------------------------------------------

EKZ_PORTAL_URL = "https://my.ekz.ch"
EKZ_LOGIN_URL = f"{EKZ_PORTAL_URL}/login"
EKZ_API_BASE = f"{EKZ_PORTAL_URL}/api/portal-services/consumption-view/v1"

# Pages Keycloak may show between the password form and the portal.
MAX_LOGIN_STEPS = 6
MAX_OTP_ATTEMPTS = 2

# myEKZ accepts each TOTP code only once, so remember the time-step of the last
# code we used and never send a second code from the same step.
_last_totp_step = -1


def next_totp_code(totp: pyotp.TOTP) -> str:
    """Return a TOTP code that has not been used yet, waiting for the next window if needed."""
    global _last_totp_step
    now = time.time()
    step = int(now // totp.interval)
    if step <= _last_totp_step:
        wait = (_last_totp_step + 1) * totp.interval - now + 1
        logger.info("Waiting %.0fs for the next 2FA code window...", wait)
        time.sleep(wait)
        now = time.time()
        step = int(now // totp.interval)
    _last_totp_step = step
    return totp.at(int(now))


def _form_action(form: Any, page_url: str) -> str:
    """Absolute URL a form posts to, or "" if the form has no action."""
    action = form.get("action", "") if form is not None else ""
    return urljoin(page_url, action) if action else ""


def _login_feedback(soup: BeautifulSoup) -> str:
    """Error text Keycloak shows on a login page, if any."""
    el = (soup.find(class_="alert-error") or soup.find(class_="kc-feedback-text")
          or soup.find(id=re.compile(r"^input-error")))
    return el.get_text(" ", strip=True) if el else ""


def ekz_login(session: requests.Session, username: str, password: str, totp: pyotp.TOTP | None = None) -> bool:
    logger.info("Logging in to myEKZ...")
    portal_host = urlparse(EKZ_PORTAL_URL).netloc
    resp = session.get(EKZ_LOGIN_URL, timeout=30, allow_redirects=True)
    if resp.status_code != 200:
        logger.error("Failed to load login page: %d", resp.status_code)
        return False

    soup = BeautifulSoup(resp.text, "html.parser")
    form = soup.find("form", id="kc-form-login") or soup.find("form", attrs={"action": True}) or soup.find("form")
    if form is None:
        logger.error("Could not find login form")
        return False

    action_url = _form_action(form, resp.url)
    if not action_url:
        return False

    resp = session.post(action_url, data={"username": username, "password": password}, timeout=30, allow_redirects=True)

    # Keycloak may now show further pages (2FA code, "add your mobile number")
    # before it sends us back to the portal. Work through them one at a time.
    otp_attempts = 0
    for _ in range(MAX_LOGIN_STEPS):
        if urlparse(resp.url).netloc == portal_host:
            if resp.status_code == 200:
                logger.info("Login successful%s", " (2FA code accepted)" if otp_attempts else "")
                return True
            logger.error("Login failed: myEKZ portal answered HTTP %d after login", resp.status_code)
            return False

        soup = BeautifulSoup(resp.text, "html.parser")

        if "ensu_mobile_number_config" in resp.url:
            action_url = _form_action(soup.find("form"), resp.url)
            if "ensu_mobile_number_config" not in action_url:
                logger.error("Login failed: could not skip the myEKZ mobile-number prompt")
                return False
            logger.info("Skipping the myEKZ mobile-number prompt")
            resp = session.post(action_url, data={"mobile_number": "", "cancel": "Später einrichten"},
                                timeout=30, allow_redirects=True)
            continue

        otp_form = soup.find("form", id="kc-otp-login-form")
        if otp_form is not None:
            if totp is None:
                logger.error("Login failed: 2FA is enabled on this myEKZ account — set EKZ_TOTP_SECRET (see README)")
                return False
            if otp_attempts >= MAX_OTP_ATTEMPTS:
                logger.error(
                    "Login failed: myEKZ rejected the 2FA code %d times (%s). Check that EKZ_TOTP_SECRET is the "
                    "secret of the authenticator currently registered on myEKZ, and that the host clock is "
                    "correct (container time is %s UTC).",
                    otp_attempts, _login_feedback(soup) or "no reason given",
                    datetime.fromtimestamp(time.time(), ZoneInfo("UTC")).strftime("%Y-%m-%d %H:%M:%S"),
                )
                return False
            action_url = _form_action(otp_form, resp.url)
            if not action_url:
                logger.error("Login failed: 2FA form has no target")
                return False
            if otp_attempts:
                logger.warning("myEKZ rejected the 2FA code (%s) — retrying once with the next code",
                               _login_feedback(soup) or "no reason given")
            elif len(otp_form.find_all("input", attrs={"name": "selectedCredentialId"})) > 1:
                logger.warning("Several authenticators are registered on myEKZ — the code is checked against "
                               "the default one, which must be the one EKZ_TOTP_SECRET belongs to")
            code = next_totp_code(totp)
            otp_attempts += 1
            resp = session.post(action_url, data={"otp": code}, timeout=30, allow_redirects=True)
            continue

        if soup.find("form", id="kc-sms-code-login-form") is not None:
            logger.error("Login failed: myEKZ asks for an SMS code, which cannot be automated — switch the "
                         "account's second factor to an authenticator app and set EKZ_TOTP_SECRET")
            return False

        form_ids = [f.get("id") or "(no id)" for f in soup.find_all("form")]
        logger.error("Login failed: %s (HTTP %d at %s%s, forms: %s)",
                     _login_feedback(soup) or "unknown", resp.status_code,
                     urlparse(resp.url).netloc, urlparse(resp.url).path, ", ".join(form_ids) or "none")
        return False

    logger.error("Login failed: still not logged in after %d steps", MAX_LOGIN_STEPS)
    return False


def discover_installation_id(session: requests.Session) -> str | None:
    logger.info("Auto-discovering installation ID...")
    resp = session.get(f"{EKZ_API_BASE}/installation-selection-data?installationVariant=CONSUMPTION", timeout=30)
    if resp.status_code != 200:
        logger.error("Failed to fetch installation data: %d", resp.status_code)
        return None
    data = resp.json()
    for entry in data.get("eanl", []):
        if isinstance(entry, dict) and entry.get("sparte") == "ELECTRICITY" and entry.get("anlage"):
            logger.info("Discovered installation ID: %s", entry["anlage"])
            return str(entry["anlage"])
    for entry in data.get("contracts", []):
        if isinstance(entry, dict) and entry.get("anlage"):
            return str(entry["anlage"])
    logger.error("Could not find installation ID")
    return None


def api_fetch(session: requests.Session, url: str, delay: float) -> dict[str, Any] | list | None:
    """Fetch from API with rate limiting."""
    logger.debug("API GET: %s", url)
    time.sleep(delay)  # Rate limit: wait BEFORE the call
    resp = session.get(url, timeout=30)
    if resp.status_code == 401:
        logger.error("Unauthorized — session expired")
        return None
    if resp.status_code != 200:
        logger.error("API %d: %s", resp.status_code, resp.text[:300])
        return None
    return resp.json()


# ---------------------------------------------------------------------------
# 15-min interval fetch (existing daily detail)
# ---------------------------------------------------------------------------

def fetch_15min(session: requests.Session, installation_id: str, target_date: datetime, delay: float) -> dict[str, Any] | None:
    date_from = (target_date - timedelta(days=1)).strftime("%Y-%m-%d")
    date_to = (target_date + timedelta(days=1)).strftime("%Y-%m-%d")
    url = f"{EKZ_API_BASE}/consumption-data?installationId={installation_id}&from={date_from}&to={date_to}&type=PK_VERB_15MIN"
    logger.info("Fetching 15-min data for %s to %s", date_from, date_to)
    return api_fetch(session, url, delay)


def parse_15min(raw: Any, target_date: datetime, config: Config) -> DailySummary:
    empty = DailySummary(date=target_date.strftime("%Y-%m-%d"), total_kwh=0, peak_kwh=0, offpeak_kwh=0)
    if not isinstance(raw, dict):
        return empty

    def extract(series_key: str) -> tuple[float, list[IntervalReading]]:
        series = raw.get(series_key)
        if not isinstance(series, dict):
            return 0.0, []
        values = series.get("values", [])
        is_peak = series.get("tariffType", "").upper() == "HT"
        total = 0.0
        intervals: list[IntervalReading] = []
        for item in values:
            if not isinstance(item, dict) or item.get("status") == "NOT_AVAILABLE":
                continue
            ts = None
            if item.get("date") and item.get("time"):
                try:
                    ts = datetime.strptime(f"{item['date']} {item['time']}", "%Y-%m-%d %H:%M:%S")
                except ValueError:
                    continue
            if ts is None:
                continue
            kwh = float(item.get("value", 0) or 0)
            total += kwh
            intervals.append(IntervalReading(timestamp=ts, kwh=kwh, is_peak=is_peak))
        return total, intervals

    pk, pi = extract("seriesHt")
    ok, oi = extract("seriesNt")
    if not pi and not oi:
        ck, ci = extract("series")
        if ci:
            for iv in ci:
                wd = iv.timestamp.weekday() < 5
                if wd and config.peak_hour_start <= iv.timestamp.hour < config.peak_hour_end:
                    pk += iv.kwh
                    pi.append(IntervalReading(timestamp=iv.timestamp, kwh=iv.kwh, is_peak=True))
                else:
                    ok += iv.kwh
                    oi.append(IntervalReading(timestamp=iv.timestamp, kwh=iv.kwh, is_peak=False))

    intervals = sorted(pi + oi, key=lambda r: r.timestamp)
    if not intervals:
        return empty

    # The fetch window spans several days (the profile chart shows all of
    # them), but the daily totals must only cover the target day.
    target_day = target_date.date()
    day_ivs = [iv for iv in intervals if iv.timestamp.date() == target_day]
    pk = sum(iv.kwh for iv in day_ivs if iv.is_peak)
    ok = sum(iv.kwh for iv in day_ivs if not iv.is_peak)

    return DailySummary(
        date=target_date.strftime("%Y-%m-%d"), total_kwh=round(pk + ok, 4), peak_kwh=round(pk, 4), offpeak_kwh=round(ok, 4),
        intervals=intervals,
    )


# ---------------------------------------------------------------------------
# Monthly daily fetch (for backfill / history)
# ---------------------------------------------------------------------------

def fetch_month_daily(session: requests.Session, installation_id: str, year: int, month: int, delay: float) -> dict[str, Any] | None:
    last_day = calendar.monthrange(year, month)[1]
    date_from = f"{year:04d}-{month:02d}-01"
    date_to = f"{year:04d}-{month:02d}-{last_day:02d}"
    url = f"{EKZ_API_BASE}/consumption-data?installationId={installation_id}&from={date_from}&to={date_to}&type=PK_VERB_TAG_METER"
    logger.info("Fetching monthly daily data: %s to %s", date_from, date_to)
    return api_fetch(session, url, delay)


def parse_month_daily(raw: Any, year: int, month: int) -> list[dict[str, Any]]:
    """Parse monthly daily API response into a list of daily records."""
    if not isinstance(raw, dict):
        logger.warning("parse_month_daily %04d-%02d: response is not a dict (type=%s)", year, month, type(raw).__name__)
        return []

    month_prefix = f"{year:04d}-{month:02d}"
    # Log available keys for debugging
    logger.debug("parse_month_daily %s: response keys=%s", month_prefix, list(raw.keys()))

    def extract_series(key: str) -> dict[str, float]:
        """Returns {date_str: kwh} for a series."""
        series = raw.get(key)
        if not isinstance(series, dict):
            return {}
        result: dict[str, float] = {}
        for item in series.get("values", []):
            if not isinstance(item, dict):
                continue
            date = item.get("date", "")
            if not date.startswith(month_prefix):
                continue
            if item.get("status") == "NOT_AVAILABLE":
                continue
            kwh = float(item.get("value", 0) or 0)
            result[date] = kwh
        return result

    ht_data = extract_series("seriesHt")
    nt_data = extract_series("seriesNt")

    # Fallback: if API returns combined "series" instead of HT/NT split,
    # assign all consumption to HT (matches parse_15min behaviour).
    if not ht_data and not nt_data:
        combined = extract_series("series")
        if combined:
            ht_data = combined
            logger.info("Daily data for %s: using combined 'series' (no HT/NT split)", month_prefix)

    if not ht_data and not nt_data:
        logger.warning("parse_month_daily %s: no data in seriesHt/seriesNt/series — check API response", month_prefix)

    all_dates = sorted(set(list(ht_data.keys()) + list(nt_data.keys())))
    records: list[dict[str, Any]] = []
    for date in all_dates:
        ht = ht_data.get(date, 0)
        nt = nt_data.get(date, 0)
        records.append({
            "date": date,
            "ht_kwh": round(ht, 2),
            "nt_kwh": round(nt, 2),
            "total_kwh": round(ht + nt, 2),
        })
    logger.info("parse_month_daily %s: %d records parsed", month_prefix, len(records))

    logger.info("Parsed %d days for %s (HT=%.1f, NT=%.1f kWh)", len(records), month_prefix,
                sum(r["ht_kwh"] for r in records), sum(r["nt_kwh"] for r in records))
    return records



# ---------------------------------------------------------------------------
# Backfill logic
# ---------------------------------------------------------------------------

def generate_month_range(start_date: str) -> list[tuple[int, int]]:
    """Generate (year, month) tuples from start_date to current month."""
    start = datetime.strptime(start_date, "%Y-%m-%d")
    now = datetime.now()
    months: list[tuple[int, int]] = []
    y, m = start.year, start.month
    while (y, m) <= (now.year, now.month):
        months.append((y, m))
        m += 1
        if m > 12:
            m = 1
            y += 1
    return months


def run_backfill(session: requests.Session, installation_id: str, config: Config, cache: HistoryCache) -> int:
    """Fetch all missing months. Returns number of API calls made."""
    months = generate_month_range(config.backfill_from)
    api_calls = 0
    skipped = 0
    fetched = 0

    logger.info("Backfill: %d months from %s to now", len(months), config.backfill_from)

    for year, month in months:
        if cache.has_complete_month(year, month):
            skipped += 1
            continue

        raw = fetch_month_daily(session, installation_id, year, month, config.api_delay_seconds)
        api_calls += 1
        if raw is None:
            logger.warning("Failed to fetch %04d-%02d — skipping", year, month)
            continue

        records = parse_month_daily(raw, year, month)
        if records:
            cache.set_month(year, month, records)
            fetched += 1

        # Save after each month in case we get interrupted
        cache.save()

    logger.info("Backfill complete: %d fetched, %d cached/skipped, %d API calls", fetched, skipped, api_calls)
    return api_calls


# ---------------------------------------------------------------------------
# MQTT publishing
# ---------------------------------------------------------------------------

DEVICE_INFO = {
    "identifiers": ["ekz_energy_monitor"],
    "name": "EKZ Energy Monitor",
    "manufacturer": "EKZ",
    "model": "myEKZ Smart Meter",
    "sw_version": "5.3.0",
}


def publish_ha_discovery(client: mqtt.Client, config: Config) -> None:
    # Scalar sensors: (key, name, unit, dev_class, state_class, icon, sub_topic)
    sensors = [
        ("total_kwh", "Daily Total Consumption", "kWh", "energy", "total", "mdi:lightning-bolt", "daily"),
        ("peak_kwh", "Daily Peak Consumption", "kWh", "energy", "total", "mdi:sun-clock", "daily"),
        ("offpeak_kwh", "Daily Off-Peak Consumption", "kWh", "energy", "total", "mdi:moon-waning-crescent", "daily"),
        ("date", "Data Date", None, None, None, "mdi:calendar", "daily"),
        ("power", "Latest 15min Power", "W", "power", "measurement", "mdi:flash", "interval"),
        ("interval_kwh", "Latest 15min Energy", "kWh", "energy", "measurement", "mdi:meter-electric", "interval"),
        ("interval_time", "Latest Interval Time", None, "timestamp", None, "mdi:clock-outline", "interval"),
        # Meter sensors for HA Energy Dashboard (topic: meter)
        ("meter_ht", "Meter HT", "kWh", "energy", "total_increasing", "mdi:meter-electric", "meter"),
        ("meter_nt", "Meter NT", "kWh", "energy", "total_increasing", "mdi:meter-electric-outline", "meter"),
        # History-derived scalar sensors (topic: totals)
        ("ytd_total", "Year-to-Date Total", "kWh", "energy", None, "mdi:chart-timeline-variant", "totals"),
        ("ytd_ht", "Year-to-Date HT", "kWh", "energy", None, "mdi:sun-clock", "totals"),
        ("ytd_nt", "Year-to-Date NT", "kWh", "energy", None, "mdi:moon-waning-crescent", "totals"),
        ("mtd_total", "Month-to-Date Total", "kWh", "energy", None, "mdi:calendar-month", "totals"),
        ("mtd_ht", "Month-to-Date HT", "kWh", "energy", None, "mdi:sun-clock", "totals"),
        ("mtd_nt", "Month-to-Date NT", "kWh", "energy", None, "mdi:moon-waning-crescent", "totals"),
    ]

    for key, name, unit, dev_class, state_class, icon, sub_topic in sensors:
        topic = f"{config.ha_discovery_prefix}/sensor/ekz_energy/{key}/config"
        payload: dict[str, Any] = {
            "name": name,
            "unique_id": f"ekz_energy_{key}",
            "state_topic": f"{config.mqtt_topic_prefix}/{sub_topic}",
            "value_template": f"{{{{ value_json.{key} }}}}",
            "device": DEVICE_INFO,
            "icon": icon,
        }
        if unit:
            payload["unit_of_measurement"] = unit
        if dev_class:
            payload["device_class"] = dev_class
        if state_class:
            payload["state_class"] = state_class
        client.publish(topic, json.dumps(payload), retain=True)

    # Dedicated array entities (each has own json_attributes_topic)
    array_entities = [
        ("power_profile", "Power Profile", "profile", "mdi:chart-line"),
        ("daily_history", "Daily History", "daily_history", "mdi:chart-bar"),
        ("monthly_summary", "Monthly Summary", "monthly_summary", "mdi:chart-timeline-variant"),
    ]
    for key, name, sub_topic, icon in array_entities:
        topic = f"{config.ha_discovery_prefix}/sensor/ekz_energy/{key}/config"
        payload = {
            "name": name,
            "unique_id": f"ekz_energy_{key}",
            "state_topic": f"{config.mqtt_topic_prefix}/{sub_topic}",
            "value_template": "{{ value_json.state }}",
            "json_attributes_topic": f"{config.mqtt_topic_prefix}/{sub_topic}",
            "device": DEVICE_INFO,
            "icon": icon,
        }
        client.publish(topic, json.dumps(payload), retain=True)


def publish_daily_summary(client: mqtt.Client, summary: DailySummary, config: Config) -> None:
    datetimes = [iv.timestamp.strftime("%Y-%m-%dT%H:%M:%S") for iv in summary.intervals]
    watts = [round(iv.kwh * 4 * 1000, 1) for iv in summary.intervals]
    kwh_vals = [round(iv.kwh, 4) for iv in summary.intervals]
    ht_nt = ["HT" if iv.is_peak else "NT" for iv in summary.intervals]
    cum = []
    running = 0.0
    for iv in summary.intervals:
        running += iv.kwh
        cum.append(round(running, 4))

    # Scalars only on daily topic (no more profile arrays here)
    daily_state = {
        "total_kwh": summary.total_kwh, "peak_kwh": summary.peak_kwh, "offpeak_kwh": summary.offpeak_kwh,
        "date": summary.date,
    }
    client.publish(f"{config.mqtt_topic_prefix}/daily", json.dumps(daily_state), retain=True)

    # Profile arrays on dedicated topic
    profile_state = {
        "state": len(summary.intervals),
        "profile_datetimes": datetimes, "profile_watts": watts, "profile_kwh": kwh_vals,
        "profile_ht_nt": ht_nt, "profile_cumulative": cum,
    }
    client.publish(f"{config.mqtt_topic_prefix}/profile", json.dumps(profile_state), retain=True)
    logger.info("Published daily: %.2f kWh (%d intervals)", summary.total_kwh, len(summary.intervals))

    if summary.intervals:
        last = summary.intervals[-1]
        client.publish(f"{config.mqtt_topic_prefix}/interval", json.dumps({
            "power": round(last.kwh * 4 * 1000, 1), "interval_kwh": round(last.kwh, 4),
            "interval_time": last.timestamp.replace(tzinfo=LOCAL_TZ).isoformat(),
        }), retain=True)


def publish_history(client: mqtt.Client, cache: HistoryCache, config: Config) -> None:
    """Publish history-derived sensors split into focused topics."""
    now = datetime.now()
    ytd = cache.compute_yearly_totals(now.year)
    mtd = cache.compute_monthly_totals(now.year, now.month)

    # 1. Scalar totals only
    totals_payload = {
        "ytd_total": ytd["total_kwh"], "ytd_ht": ytd["ht_kwh"], "ytd_nt": ytd["nt_kwh"],
        "mtd_total": mtd["total_kwh"], "mtd_ht": mtd["ht_kwh"], "mtd_nt": mtd["nt_kwh"],
    }
    client.publish(f"{config.mqtt_topic_prefix}/totals", json.dumps(totals_payload), retain=True)

    # 2. Daily history arrays (last 90 days)
    all_days = cache.get_all_daily_records()
    recent_days = all_days[-90:] if len(all_days) > 90 else all_days
    daily_history_payload = {
        "state": len(recent_days),
        "history_dates": [d["date"] for d in recent_days],
        "history_ht": [d["ht_kwh"] for d in recent_days],
        "history_nt": [d["nt_kwh"] for d in recent_days],
        "history_total": [d["total_kwh"] for d in recent_days],
    }
    client.publish(f"{config.mqtt_topic_prefix}/daily_history", json.dumps(daily_history_payload), retain=True)

    # 3. Monthly summary arrays
    monthly_labels: list[str] = []
    monthly_ht: list[float] = []
    monthly_nt: list[float] = []
    monthly_total: list[float] = []
    for key in sorted(cache.data.keys()):
        m = cache.data[key]
        monthly_labels.append(key)
        monthly_ht.append(m.get("ht_kwh", 0))
        monthly_nt.append(m.get("nt_kwh", 0))
        monthly_total.append(m.get("total_kwh", 0))

    # Pre-compute Year-over-Year arrays (12 elements each, Jan-Dec)
    curr_year = str(now.year)
    prev_year = str(now.year - 1)

    def _year_array(labels: list[str], values: list[float], year: str) -> list[float]:
        result = [0.0] * 12
        for label, val in zip(labels, values):
            if label.startswith(year):
                month_idx = int(label.split("-")[1]) - 1
                result[month_idx] = val
        return result

    monthly_payload = {
        "state": len(monthly_labels),
        "monthly_labels": monthly_labels, "monthly_ht": monthly_ht, "monthly_nt": monthly_nt,
        "monthly_total": monthly_total,
        "total_prev_year": _year_array(monthly_labels, monthly_total, prev_year),
        "total_curr_year": _year_array(monthly_labels, monthly_total, curr_year),
    }
    client.publish(f"{config.mqtt_topic_prefix}/monthly_summary", json.dumps(monthly_payload), retain=True)

    # 4. Meter sensors — monotonically increasing totals for HA Energy Dashboard
    all_ht = sum(m.get("ht_kwh", 0) for m in cache.data.values())
    all_nt = sum(m.get("nt_kwh", 0) for m in cache.data.values())
    meter_payload = {"meter_ht": round(all_ht, 2), "meter_nt": round(all_nt, 2)}
    client.publish(f"{config.mqtt_topic_prefix}/meter", json.dumps(meter_payload), retain=True)

    logger.info("Published history: YTD=%.1f kWh, MTD=%.1f kWh, %d days, %d months, meter HT=%.1f NT=%.1f",
                ytd["total_kwh"], mtd["total_kwh"], len(all_days), len(monthly_labels), all_ht, all_nt)


# ---------------------------------------------------------------------------
# HA Energy Dashboard — hourly statistics import via WebSocket
# ---------------------------------------------------------------------------

def compute_hourly_deltas(summary: DailySummary) -> list[tuple[str, float, float]]:
    """Group 15-min intervals into hourly (ht_kwh, nt_kwh) deltas.

    Returns sorted list of (iso_timestamp, ht_delta, nt_delta) tuples.
    """
    if not summary.intervals:
        return []

    hourly_ht: dict[datetime, float] = {}
    hourly_nt: dict[datetime, float] = {}
    for iv in summary.intervals:
        hour_key = iv.timestamp.replace(minute=0, second=0, microsecond=0)
        if iv.is_peak:
            hourly_ht[hour_key] = hourly_ht.get(hour_key, 0) + iv.kwh
        else:
            hourly_nt[hour_key] = hourly_nt.get(hour_key, 0) + iv.kwh

    all_hours = sorted(set(hourly_ht) | set(hourly_nt))
    return [
        (hour.replace(tzinfo=LOCAL_TZ).isoformat(),
         hourly_ht.get(hour, 0),
         hourly_nt.get(hour, 0))
        for hour in all_hours
    ]


def _ws_recv_result(ws: Any, msg_id: int) -> dict[str, Any]:
    """Receive a WS result, skipping any interleaved event messages."""
    for _ in range(5):
        msg = json.loads(ws.recv())
        if msg.get("id") == msg_id:
            return msg
    return msg  # return whatever we got


def import_ha_statistics(config: Config, hourly_deltas: list[tuple[str, float, float]]) -> None:
    """Import hourly meter statistics into HA via WebSocket API.

    Uses *external statistics* (source ``ekz_energy``, colon-delimited IDs)
    so the recorder cannot interfere.  The user must add ``ekz_energy:meter_ht``
    and ``ekz_energy:meter_nt`` as grid-consumption entities in the HA Energy
    Dashboard (Settings → Dashboards → Energy).
    """
    if not hourly_deltas:
        return

    try:
        import websocket  # noqa: import only when needed
    except ImportError:
        logger.warning("websocket-client not installed — skipping HA statistics import")
        return

    ws_url = config.ha_url.replace("https://", "wss://").replace("http://", "ws://") + "/api/websocket"
    logger.info("Importing hourly statistics to HA (%d hours)...", len(hourly_deltas))

    try:
        ws = websocket.create_connection(ws_url, timeout=30)

        # 1. Auth
        msg = json.loads(ws.recv())
        if msg.get("type") != "auth_required":
            logger.warning("HA WS: unexpected initial message: %s", msg.get("type"))
            ws.close()
            return
        ws.send(json.dumps({"type": "auth", "access_token": config.ha_token}))
        msg = json.loads(ws.recv())
        if msg.get("type") != "auth_ok":
            logger.error("HA WS: auth failed: %s", msg.get("message", "unknown"))
            ws.close()
            return

        msg_id = 1
        first_hour = hourly_deltas[0][0]

        # 2. External statistics entities — owned by us, no recorder conflicts
        ext_sensors = [
            ("ekz_energy:meter_ht", "EKZ Meter HT (hourly)"),
            ("ekz_energy:meter_nt", "EKZ Meter NT (hourly)"),
        ]

        # Query existing external stats for reference (sum continuity)
        ref: dict[str, float] = {}  # statistic_id -> last sum
        for statistic_id, name in ext_sensors:
            ws.send(json.dumps({
                "id": msg_id,
                "type": "recorder/statistics_during_period",
                "start_time": "1970-01-01T00:00:00+00:00",
                "end_time": first_hour,
                "statistic_ids": [statistic_id],
                "period": "hour",
                "types": ["sum"],
            }))
            result = _ws_recv_result(ws, msg_id)
            msg_id += 1
            entries = result.get("result", {}).get(statistic_id, [])
            if entries:
                ref[statistic_id] = entries[-1].get("sum", 0)
                logger.info("HA WS: %s ref sum=%.2f", name, ref[statistic_id])
            else:
                ref[statistic_id] = 0.0

        # 3. Build and import stats for each sensor
        for statistic_id, name in ext_sensors:
            is_ht = "ht" in statistic_id
            running_sum = ref[statistic_id]
            stats: list[dict[str, Any]] = []

            for ts, ht_delta, nt_delta in hourly_deltas:
                delta = ht_delta if is_ht else nt_delta
                running_sum += delta
                stats.append({
                    "start": ts,
                    "state": round(running_sum, 4),
                    "sum": round(running_sum, 4),
                })

            ws.send(json.dumps({
                "id": msg_id,
                "type": "recorder/import_statistics",
                "metadata": {
                    "has_mean": False, "has_sum": True,
                    "statistic_id": statistic_id,
                    "source": "ekz_energy",
                    "name": name,
                    "unit_of_measurement": "kWh",
                },
                "stats": stats,
            }))
            result = _ws_recv_result(ws, msg_id)
            msg_id += 1

            if result.get("success") is True:
                logger.info("HA WS: %s — imported %d hours (sum %.2f→%.2f)",
                            name, len(stats), ref[statistic_id], running_sum)
            else:
                logger.warning("HA WS: %s import error: %s", name, result.get("error", result))

        # 4. Brief wait for async DB commit, then verify
        time.sleep(3)
        first_ts = hourly_deltas[0][0]
        last_ts = hourly_deltas[-1][0]
        for statistic_id, name in ext_sensors:
            ws.send(json.dumps({
                "id": msg_id,
                "type": "recorder/statistics_during_period",
                "start_time": first_ts,
                "end_time": last_ts,
                "statistic_ids": [statistic_id],
                "period": "hour",
                "types": ["sum"],
            }))
            result = _ws_recv_result(ws, msg_id)
            msg_id += 1
            entries = result.get("result", {}).get(statistic_id, [])
            if entries:
                logger.info("HA WS verify %s: %d entries, sum %.4f→%.4f",
                            name, len(entries),
                            entries[0].get("sum", 0), entries[-1].get("sum", 0))
            else:
                logger.warning("HA WS verify %s: NO entries found after import!", name)

        ws.close()
        logger.info("HA statistics import complete")

    except Exception as e:
        logger.warning("HA statistics import failed (non-fatal): %s", e)


def connect_mqtt(config: Config) -> mqtt.Client:
    client = mqtt.Client(client_id="ekz_energy_collector", protocol=mqtt.MQTTv311)
    if config.mqtt_username:
        client.username_pw_set(config.mqtt_username, config.mqtt_password)
    logger.info("Connecting to MQTT %s:%d...", config.mqtt_host, config.mqtt_port)
    client.connect(config.mqtt_host, config.mqtt_port, keepalive=60)
    client.loop_start()
    time.sleep(1)
    return client


# ---------------------------------------------------------------------------
# Main flows
# ---------------------------------------------------------------------------

def create_session(config: Config) -> tuple[requests.Session, str] | None:
    """Login and resolve installation ID. Returns (session, installation_id) or None."""
    session = requests.Session()
    session.headers.update({"User-Agent": "Mozilla/5.0 EKZ-HA-Collector/3.0"})

    if not ekz_login(session, config.ekz_username, config.ekz_password, make_totp(config.ekz_totp_secret)):
        return None

    installation_id = config.ekz_installation_id
    if not installation_id:
        result = discover_installation_id(session)
        if result is None:
            return None
        installation_id = result

    return session, installation_id


def run_daily_fetch(session: requests.Session, installation_id: str, config: Config,
                    cache: HistoryCache) -> DailySummary | None:
    """Fetch daily 15-min data + refresh current month's daily data."""
    # 1. Fetch 15-min detail for target day
    target_date = datetime.now() - timedelta(days=config.fetch_days_back)
    raw = fetch_15min(session, installation_id, target_date, config.api_delay_seconds)
    if raw is None:
        return None

    summary = parse_15min(raw, target_date, config)
    logger.info("%s | %.2f kWh (HT:%.2f NT:%.2f)",
                summary.date, summary.total_kwh, summary.peak_kwh, summary.offpeak_kwh)

    # 2. Refresh current month's daily data (1 extra API call), plus the
    #    previous month until it has settled (its last days arrive late).
    now = datetime.now()
    prev = now.replace(day=1) - timedelta(days=1)
    months = [(now.year, now.month)]
    if not cache.has_complete_month(prev.year, prev.month):
        months.insert(0, (prev.year, prev.month))
    for year, month in months:
        raw_month = fetch_month_daily(session, installation_id, year, month, config.api_delay_seconds)
        if raw_month:
            records = parse_month_daily(raw_month, year, month)
            if records:
                cache.set_month(year, month, records)

    # 3. Daily series lags behind the 15-min data: fill the gap meanwhile
    cache.patch_days_from_intervals(summary.intervals)
    cache.save()

    return summary


def run_once(config: Config, cache: HistoryCache,
             existing: tuple[requests.Session, str] | None = None) -> bool:
    """Run one fetch + publish cycle. Reuses ``existing`` (session, installation_id) if given."""
    result = existing or create_session(config)
    if result is None:
        return False
    session, installation_id = result

    summary = run_daily_fetch(session, installation_id, config, cache)
    if summary is None:
        return False

    mqtt_client = connect_mqtt(config)
    try:
        publish_ha_discovery(mqtt_client, config)
        time.sleep(0.5)
        publish_history(mqtt_client, cache, config)

        if summary.total_kwh == 0 and not summary.intervals:
            logger.warning("No 15-min data for %s — daily summary skipped, history still published", summary.date)
        else:
            publish_daily_summary(mqtt_client, summary, config)
        time.sleep(1)
    finally:
        mqtt_client.loop_stop()
        mqtt_client.disconnect()

    # Import hourly statistics into HA Energy Dashboard (if configured)
    if config.ha_url and config.ha_token and summary.intervals:
        hourly_deltas = compute_hourly_deltas(summary)
        import_ha_statistics(config, hourly_deltas)

    return True


def run_backfill_mode(config: Config, cache: HistoryCache) -> bool:
    result = create_session(config)
    if result is None:
        return False
    session, installation_id = result

    api_calls = run_backfill(session, installation_id, config, cache)
    logger.info("Backfill used %d API calls", api_calls)

    mqtt_client = connect_mqtt(config)
    try:
        publish_ha_discovery(mqtt_client, config)
        time.sleep(0.5)
        publish_history(mqtt_client, cache, config)
        time.sleep(1)
    finally:
        mqtt_client.loop_stop()
        mqtt_client.disconnect()
    return True


def run_login_test(config: Config) -> bool:
    """Log in and resolve the installation ID — nothing is fetched or published."""
    result = create_session(config)
    if result is None:
        logger.error("Login test FAILED — see the message above")
        return False
    logger.info("Login test OK — 2FA: %s, installation ID: %s",
                "TOTP" if config.ekz_totp_secret else "not configured", result[1])
    return True


def main() -> None:
    log_level = os.environ.get("LOG_LEVEL", "INFO").upper()
    logging.basicConfig(
        level=getattr(logging, log_level, logging.INFO),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    try:
        config = Config.from_env()
    except ValueError as e:
        logger.error("Config error: %s", e)
        sys.exit(1)

    logger.info("EKZ Energy Collector v5.3 (mode=%s)", config.mode)

    if config.mode == "login-test":
        sys.exit(0 if run_login_test(config) else 1)

    cache = HistoryCache(config.data_dir)

    if config.mode == "backfill":
        success = run_backfill_mode(config, cache)
        sys.exit(0 if success else 1)

    if config.mode == "oneshot":
        success = run_once(config, cache)
        sys.exit(0 if success else 1)

    # --- Daemon mode ---
    # Run backfill on first start if cache is empty. The session is handed on
    # to the first fetch cycle so we only log in once.
    startup_session: tuple[requests.Session, str] | None = None
    if not cache.data:
        logger.info("Cache empty — running initial backfill...")
        startup_session = create_session(config)
        if startup_session:
            session, installation_id = startup_session
            run_backfill(session, installation_id, config, cache)

    logger.info("Daemon mode — fetching every %.1fh", config.schedule_hours)

    shutdown = False

    def handle_signal(signum: int, _frame: Any) -> None:
        nonlocal shutdown
        logger.info("Signal %d — shutting down", signum)
        shutdown = True

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    while not shutdown:
        try:
            run_once(config, cache, startup_session)
        except Exception:
            logger.exception("Error during fetch cycle")
        startup_session = None

        sleep_sec = config.schedule_hours * 3600
        next_run = datetime.now() + timedelta(seconds=sleep_sec)
        logger.info("Next fetch at ~%s", next_run.strftime("%H:%M"))

        slept = 0.0
        while slept < sleep_sec and not shutdown:
            time.sleep(min(30, sleep_sec - slept))
            slept += 30

    logger.info("Shutdown complete")


if __name__ == "__main__":
    main()
