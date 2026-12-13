"""Tests for the myEKZ login flow (password, TOTP 2FA, interposed pages).

myEKZ itself is replaced by two local HTTP servers that imitate the pages its
Keycloak login shows: a "portal" (my.ekz.ch) and a "login" host (login.ekz.ch).

Run from the repository root:

    pip install -r app/requirements.txt pytest
    pytest tests/
"""

import json
import logging
import pathlib
import sys
import threading
from http.cookies import SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import pyotp
import pytest
import requests

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "app"))

import ekz_collector  # noqa: E402

USERNAME = "user@example.com"
PASSWORD = "correct horse"
SECRET = "JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP"
INSTALLATION_ID = "12345"
REALM = "/auth/realms/myEKZ"


class FakeTime:
    """Stands in for the ``time`` module inside ekz_collector so waits are instant."""

    def __init__(self, start: float = 1_800_000_010.0) -> None:
        self.now = start
        self.sleeps: list[float] = []

    def time(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


class MockEkz:
    """Imitates the myEKZ portal and its Keycloak login pages."""

    def __init__(self, clock: FakeTime) -> None:
        self.clock = clock
        self.second_factor = "none"   # "none" | "totp" | "sms"
        self.mobile_prompt = False
        self.reject_otp_times = 0     # reject this many otherwise-valid codes
        self.otp_posts: list[str] = []
        self.used_steps: set[int] = set()
        self.password_posts = 0
        self.mobile_skips = 0
        self.portal = self._serve(self._portal)
        self.keycloak = self._serve(self._keycloak)
        self.portal_url = f"http://127.0.0.1:{self.portal.server_address[1]}"
        self.keycloak_url = f"http://127.0.0.1:{self.keycloak.server_address[1]}"

    # -- plumbing ----------------------------------------------------------

    def _serve(self, route):
        class Handler(BaseHTTPRequestHandler):
            def _handle(self):
                length = int(self.headers.get("Content-Length", 0))
                form = {k: v[0] for k, v in parse_qs(self.rfile.read(length).decode(), keep_blank_values=True).items()}
                cookies = SimpleCookie(self.headers.get("Cookie", ""))
                status, headers, body = route(self.command, urlparse(self.path), form, cookies)
                payload = body.encode()
                self.send_response(status)
                for key, value in headers.items():
                    self.send_header(key, value)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            do_GET = do_POST = _handle

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        return server

    def stop(self) -> None:
        for server in (self.portal, self.keycloak):
            server.shutdown()
            server.server_close()

    @staticmethod
    def _html(body: str, status: int = 200):
        return status, {"Content-Type": "text/html; charset=utf-8"}, f"<html><body>{body}</body></html>"

    @staticmethod
    def _redirect(url: str, cookie: str = ""):
        headers = {"Location": url}
        if cookie:
            headers["Set-Cookie"] = cookie
        return 302, headers, ""

    def _action(self, kind: str, execution: str) -> str:
        # Like the real thing, the URL carries the portal address in a parameter;
        # the login code must not mistake that for "we are on the portal".
        return (f"{self.keycloak_url}{REALM}/login-actions/{kind}?session_code=abc&amp;execution={execution}"
                f"&amp;client_id=cos-myekz-webapp&amp;redirect_uri={self.portal_url}/login/oauth2/code/x")

    # -- pages -------------------------------------------------------------

    def _login_page(self, error: str = ""):
        feedback = f'<span id="input-error" class="kc-feedback-text">{error}</span>' if error else ""
        return self._html(
            f'<form id="kc-form-login" action="{self._action("authenticate", "password")}" method="post">'
            f'<input name="username"><input name="password" type="password">{feedback}</form>')

    def _otp_page(self, error: str = ""):
        feedback = f'<span id="input-error-otp-code">{error}</span>' if error else ""
        return self._html(
            f'<form id="kc-otp-login-form" action="{self._action("authenticate", "otp")}" method="post">'
            f'<input id="otp" name="otp" type="text">{feedback}</form>')

    def _sms_page(self):
        return self._html(
            f'<form id="kc-sms-code-login-form" action="{self._action("authenticate", "sms")}" method="post">'
            f'<input name="code"></form>')

    def _mobile_page(self):
        return self._html(
            f'<form action="{self._action("required-action", "ensu_mobile_number_config")}" method="post">'
            f'<input name="mobile_number"><button name="cancel">Später einrichten</button></form>')

    def _authenticated(self):
        if self.mobile_prompt:
            return self._redirect(f"{self.keycloak_url}{REALM}/login-actions/required-action"
                                  f"?execution=ensu_mobile_number_config&client_id=cos-myekz-webapp")
        return self._finish()

    def _finish(self):
        return self._redirect(f"{self.portal_url}/login/oauth2/code/x?code=granted")

    # -- routing -----------------------------------------------------------

    def _keycloak(self, method, url, form, cookies):
        execution = parse_qs(url.query).get("execution", [""])[0]
        if url.path == f"{REALM}/protocol/openid-connect/auth":
            return self._login_page()

        if url.path == f"{REALM}/login-actions/authenticate" and method == "POST":
            if execution == "password":
                self.password_posts += 1
                if form.get("username") != USERNAME or form.get("password") != PASSWORD:
                    return self._login_page("Ungültiger Benutzername oder Passwort.")
                if self.second_factor == "totp":
                    return self._otp_page()
                if self.second_factor == "sms":
                    return self._sms_page()
                return self._authenticated()
            if execution == "otp":
                code = form.get("otp", "")
                self.otp_posts.append(code)
                step = int(self.clock.time() // 30)
                valid = code == pyotp.TOTP(SECRET).at(int(self.clock.time())) and step not in self.used_steps
                if valid and self.reject_otp_times > 0:
                    self.reject_otp_times -= 1
                    self.used_steps.add(step)
                    valid = False
                if not valid:
                    return self._otp_page("Ungültiger Authenticator-Code.")
                self.used_steps.add(step)
                return self._authenticated()

        if url.path == f"{REALM}/login-actions/required-action":
            if method == "GET":
                return self._mobile_page()
            if "cancel" in form and execution == "ensu_mobile_number_config":
                self.mobile_skips += 1
                return self._finish()

        return self._html("not found", 404)

    def _portal(self, method, url, form, cookies):
        logged_in = "portal_session" in cookies
        if url.path == "/login":
            if logged_in:
                return self._redirect(f"{self.portal_url}/")
            return self._redirect(
                f"{self.keycloak_url}{REALM}/protocol/openid-connect/auth?response_type=code"
                f"&client_id=cos-myekz-webapp&redirect_uri={self.portal_url}/login/oauth2/code/x")
        if url.path == "/login/oauth2/code/x":
            return self._redirect(f"{self.portal_url}/", cookie="portal_session=ok; Path=/")
        if url.path == "/":
            return self._html("myEKZ Startseite")
        if url.path == "/api/portal-services/consumption-view/v1/installation-selection-data":
            if not logged_in:
                return 401, {}, ""
            body = json.dumps({"eanl": [{"sparte": "ELECTRICITY", "anlage": INSTALLATION_ID}]})
            return 200, {"Content-Type": "application/json"}, body
        return self._html("not found", 404)


@pytest.fixture
def clock(monkeypatch):
    fake = FakeTime()
    monkeypatch.setattr(ekz_collector, "time", fake)
    monkeypatch.setattr(ekz_collector, "_last_totp_step", -1)
    return fake


@pytest.fixture
def ekz(clock, monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger="ekz_collector")
    mock = MockEkz(clock)
    monkeypatch.setattr(ekz_collector, "EKZ_PORTAL_URL", mock.portal_url)
    monkeypatch.setattr(ekz_collector, "EKZ_LOGIN_URL", f"{mock.portal_url}/login")
    monkeypatch.setattr(ekz_collector, "EKZ_API_BASE", f"{mock.portal_url}/api/portal-services/consumption-view/v1")
    yield mock
    mock.stop()


def login(secret: str = "", password: str = PASSWORD) -> bool:
    return ekz_collector.ekz_login(requests.Session(), USERNAME, password, ekz_collector.make_totp(secret))


# ---------------------------------------------------------------------------
# Login flow
# ---------------------------------------------------------------------------

def test_login_without_2fa_still_works(ekz):
    assert login() is True
    assert ekz.otp_posts == []


def test_unused_secret_is_harmless_while_2fa_is_off(ekz):
    assert login(SECRET) is True
    assert ekz.otp_posts == []


def test_login_with_totp(ekz, clock, caplog):
    ekz.second_factor = "totp"
    assert login(SECRET) is True
    assert ekz.otp_posts == [pyotp.TOTP(SECRET).at(int(clock.time()))]
    assert clock.sleeps == []
    assert "2FA code accepted" in caplog.text


def test_secret_and_codes_are_never_logged(ekz, caplog):
    caplog.set_level(logging.DEBUG)
    ekz.second_factor = "totp"
    ekz.reject_otp_times = 1
    assert login(SECRET) is True
    assert SECRET not in caplog.text
    for code in ekz.otp_posts:
        assert code not in caplog.text


def test_2fa_enabled_but_no_secret_configured(ekz, caplog):
    ekz.second_factor = "totp"
    assert login() is False
    assert ekz.otp_posts == []
    assert "set EKZ_TOTP_SECRET" in caplog.text


def test_rejected_code_is_retried_once_in_the_next_window(ekz, clock, caplog):
    ekz.second_factor = "totp"
    ekz.reject_otp_times = 1
    assert login(SECRET) is True
    assert len(ekz.otp_posts) == 2
    assert ekz.otp_posts[0] != ekz.otp_posts[1]
    assert len(clock.sleeps) == 1 and 0 < clock.sleeps[0] <= 31
    assert "retrying once" in caplog.text


def test_wrong_secret_gives_up_after_two_attempts(ekz, caplog):
    ekz.second_factor = "totp"
    assert login("GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ") is False
    assert len(ekz.otp_posts) == 2
    assert "rejected the 2FA code 2 times" in caplog.text
    assert "host clock" in caplog.text


def test_two_logins_in_the_same_window_never_reuse_a_code(ekz, clock):
    ekz.second_factor = "totp"
    assert login(SECRET) is True
    assert login(SECRET) is True
    assert len(ekz.otp_posts) == 2
    assert len(ekz.used_steps) == 2      # both accepted, each in its own window
    assert len(clock.sleeps) == 1 and 0 < clock.sleeps[0] <= 31


def test_logins_in_different_windows_do_not_wait(ekz, clock):
    ekz.second_factor = "totp"
    assert login(SECRET) is True
    clock.now += 4 * 3600
    assert login(SECRET) is True
    assert clock.sleeps == []


def test_sms_second_factor_is_reported_clearly(ekz, caplog):
    ekz.second_factor = "sms"
    assert login(SECRET) is False
    assert "SMS code" in caplog.text


def test_mobile_number_prompt_is_skipped(ekz):
    ekz.mobile_prompt = True
    assert login() is True
    assert ekz.mobile_skips == 1


def test_mobile_number_prompt_after_totp_is_skipped(ekz):
    ekz.second_factor = "totp"
    ekz.mobile_prompt = True
    assert login(SECRET) is True
    assert ekz.mobile_skips == 1


def test_wrong_password_fails_with_the_portal_message(ekz, caplog):
    ekz.second_factor = "totp"
    assert login(SECRET, password="wrong") is False
    assert ekz.password_posts == 1
    assert ekz.otp_posts == []
    assert "Ungültiger Benutzername oder Passwort" in caplog.text
    assert "kc-form-login" in caplog.text


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("raw", [
    SECRET,
    "JBSW Y3DP EHPK 3PXP JBSW Y3DP EHPK 3PXP",
    "jbsw-y3dp-ehpk-3pxp-jbsw-y3dp-ehpk-3pxp",
    f'  "{SECRET}"  ',
    SECRET + "======",
])
def test_secret_formats_are_normalized(raw):
    assert ekz_collector.normalize_totp_secret(raw) == SECRET


def test_empty_secret_means_no_2fa():
    assert ekz_collector.normalize_totp_secret("") == ""
    assert ekz_collector.make_totp("") is None


def test_otpauth_uri_is_accepted():
    uri = f"otpauth://totp/myEKZ:user%40example.com?secret={SECRET}&issuer=myEKZ&digits=6&period=30"
    setting = ekz_collector.normalize_totp_secret(uri)
    assert ekz_collector.make_totp(setting).at(1_800_000_000) == pyotp.TOTP(SECRET).at(1_800_000_000)


@pytest.mark.parametrize("raw", ["123456", "not base32!", "JBSWY3DPE", "AAAABBBBCCCC", "otpauth://hotp/x?secret=JBSWY3DP&counter=1"])
def test_invalid_secret_is_rejected_without_echoing_it(raw):
    with pytest.raises(ValueError) as excinfo:
        ekz_collector.normalize_totp_secret(raw)
    assert "EKZ_TOTP_SECRET" in str(excinfo.value)
    assert raw not in str(excinfo.value)


def test_config_reads_secret_and_keeps_it_out_of_repr(monkeypatch):
    monkeypatch.setenv("EKZ_USERNAME", USERNAME)
    monkeypatch.setenv("EKZ_PASSWORD", PASSWORD)
    monkeypatch.setenv("MQTT_HOST", "127.0.0.1")
    monkeypatch.setenv("EKZ_TOTP_SECRET", "jbsw y3dp ehpk 3pxp jbsw y3dp ehpk 3pxp")
    config = ekz_collector.Config.from_env()
    assert config.ekz_totp_secret == SECRET
    assert SECRET not in repr(config)

    monkeypatch.setenv("EKZ_TOTP_SECRET", "not base32!")
    with pytest.raises(ValueError):
        ekz_collector.Config.from_env()


# ---------------------------------------------------------------------------
# Modes
# ---------------------------------------------------------------------------

def _config(secret: str = SECRET) -> ekz_collector.Config:
    return ekz_collector.Config(ekz_username=USERNAME, ekz_password=PASSWORD, mqtt_host="127.0.0.1",
                                ekz_totp_secret=secret, mode="login-test")


def test_login_test_mode_reports_success(ekz, caplog):
    ekz.second_factor = "totp"
    assert ekz_collector.run_login_test(_config()) is True
    assert f"installation ID: {INSTALLATION_ID}" in caplog.text


def test_login_test_mode_reports_failure(ekz, caplog):
    ekz.second_factor = "totp"
    assert ekz_collector.run_login_test(_config(secret="")) is False
    assert "Login test FAILED" in caplog.text


def test_main_in_login_test_mode_exits_cleanly(ekz, monkeypatch, tmp_path):
    ekz.second_factor = "totp"
    monkeypatch.setenv("EKZ_USERNAME", USERNAME)
    monkeypatch.setenv("EKZ_PASSWORD", PASSWORD)
    monkeypatch.setenv("MQTT_HOST", "127.0.0.1")
    monkeypatch.setenv("EKZ_TOTP_SECRET", SECRET)
    monkeypatch.setenv("MODE", "login-test")
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    with pytest.raises(SystemExit) as excinfo:
        ekz_collector.main()
    assert excinfo.value.code == 0
    assert list(tmp_path.iterdir()) == []   # nothing fetched or cached


def test_run_once_reuses_a_session_instead_of_logging_in_again(monkeypatch, tmp_path):
    def no_login(_config):
        raise AssertionError("must not log in again")

    seen = {}

    def fake_fetch(session, installation_id, config, cache):
        seen["session"], seen["installation_id"] = session, installation_id
        return None

    monkeypatch.setattr(ekz_collector, "create_session", no_login)
    monkeypatch.setattr(ekz_collector, "run_daily_fetch", fake_fetch)
    session = requests.Session()
    cache = ekz_collector.HistoryCache(str(tmp_path))
    assert ekz_collector.run_once(_config(), cache, (session, INSTALLATION_ID)) is False
    assert seen == {"session": session, "installation_id": INSTALLATION_ID}
