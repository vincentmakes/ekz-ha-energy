# EKZ Energy Collector for Home Assistant

Fetches electricity consumption from **myEKZ** and publishes to **Home Assistant** via MQTT.
Includes historical backfill, 15-minute interval charts, and YTD/MTD tracking.

## Custom Dashboard
<img width="1175" height="642" alt="Screenshot 2026-03-23 at 16 11 13" src="https://github.com/user-attachments/assets/2df608d1-2ff2-4831-9642-a8ecc42f7db3" />
<img width="1123" height="387" alt="Screenshot 2026-03-23 at 16 11 22" src="https://github.com/user-attachments/assets/b401328c-edc8-4fc5-8f28-645604d4e2ba" />
<img width="1101" height="389" alt="Screenshot 2026-03-23 at 16 11 31" src="https://github.com/user-attachments/assets/95981d7c-dce3-47f4-bf2c-0e129a2d5086" />
<img width="1071" height="389" alt="Screenshot 2026-03-23 at 16 11 45" src="https://github.com/user-attachments/assets/8793f1a2-fc5c-4425-85e0-5f6974a1a6b8" />


## Energy Dashboard (out-of-the-box HA)  
<img width="1161" height="682" alt="Screenshot 2026-03-23 at 17 14 15" src="https://github.com/user-attachments/assets/be6ddce0-2fd5-47ee-9efc-203042787d2e" />

Note there's a 4-8h delay when fetching the data as EKZ doesn't provide live data.  

## Features

- **Auto-discovers** your installation ID from myEKZ
- **Works with 2FA** — logs in unattended with your authenticator (TOTP) secret
- **Daily 15-minute intervals** with HT/NT split
- **Historical backfill** — fetches months of daily data from the EKZ API
- **Cached history** — completed months are never re-fetched
- **Rate limiting** — configurable delay between API calls (default 2s)
- **Daemon mode** with auto-backfill on first start
- **YTD / MTD totals** computed from actual API data (not just forward-looking)
- **Monthly + daily history charts** via apexcharts-card

## Quick Start

```bash
# 1. Copy files to Unraid
mkdir -p /mnt/user/appdata/ekz-ha-energy
# extract zip or copy files here

# 2. Configure
cp .env.example .env
nano .env   # Set EKZ_USERNAME, EKZ_PASSWORD, MQTT_HOST

# 3. Build and run
docker compose build
docker compose up -d

# 4. Watch the initial backfill
docker logs -f ekz-energy-collector
```

On first start with an empty cache, the collector automatically backfills
from `BACKFILL_FROM` (default: 2025-01-01). This takes ~30 seconds per month
(due to the 2s rate limit between API calls).

## Modes

| Mode | Usage | Description |
|------|-------|-------------|
| `daemon` | Default | Runs continuously, fetches every `SCHEDULE_HOURS`. Auto-backfills on first start. |
| `oneshot` | `MODE=oneshot docker compose run --rm ekz-collector` | Fetch once and exit. |
| `backfill` | `MODE=backfill docker compose run --rm ekz-collector` | Fetch all history and exit. Use to force a full re-fetch. |
| `login-test` | `docker compose run --rm -e MODE=login-test ekz-collector` | Only log in to myEKZ and exit. Nothing is fetched or published. |

## Two-Factor Authentication (TOTP)

The collector can log in to a myEKZ account that has 2FA enabled, without you
ever typing a code. You give it the **secret** behind the authenticator QR code
(`EKZ_TOTP_SECRET`), and it generates the 6-digit code itself at every login.
If `EKZ_TOTP_SECRET` is empty, nothing changes for accounts without 2FA.

### Setup

1. **Update the container first** (`docker compose build && docker compose up -d`).
   It keeps working exactly as before while 2FA is still off.
2. In your myEKZ security settings, add an **authenticator app**. On the page
   with the QR code:
   - scan the QR code with your phone as usual, **and**
   - click **"can't scan QR code"** and copy the secret it reveals
     (looks like `AAAA BBBB CCCC DDDD ...`).

   Then confirm with the code from your phone. Phone and collector now share
   this one authenticator.
3. Put the secret in `.env` (spaces between the groups are fine):
   ```
   EKZ_TOTP_SECRET=AAAA BBBB CCCC DDDD EEEE FFFF GGGG HHHH
   ```
4. Restart and verify:
   ```bash
   docker compose up -d
   docker compose run --rm -e MODE=login-test ekz-collector
   ```
   Expected: `Login successful (2FA code accepted)` and `Login test OK`.
   A one-off `rejected the 2FA code ... retrying once` warning is normal here:
   the freshly started daemon and the test may log in within the same 30 seconds,
   and myEKZ accepts each code only once.

### Good to know

- **Only authenticator-app 2FA can be automated.** If myEKZ asks for an SMS
  code instead, the collector stops with a clear message — switch the second
  factor to an authenticator app.
- **The clock must be right.** Codes are time-based, so keep NTP enabled on the
  Docker host. A rejected code is retried once with the next code; after that
  the collector gives up until the next cycle (to avoid locking the account).
- **Register one authenticator, not two.** If several are registered, myEKZ
  checks the code against the default one.
- **Security trade-off:** the secret sits in `.env` next to your password, so
  anyone who can read that file has both factors. 2FA still protects you
  against a leaked, guessed, or phished password. Keep the file private
  (`chmod 600 .env`).
- The secret and the generated codes are never written to the log.

## Rate Limiting

The collector respects `API_DELAY_SECONDS` (default: 2) between every API call.
A typical backfill of 15 months = ~15 API calls = ~30 seconds total.
In daemon mode, each cycle makes 2 API calls (15-min detail + current month daily).

## File Structure

| File | Description |
|------|-------------|
| `app/ekz_collector.py` | Main collector (login, fetch, parse, cache, MQTT) |
| `docker-compose.yml` | Unraid deployment with persistent `/data` volume |
| `.env.example` | Configuration template |
| `ha-dashboard.yaml` | HA dashboard (English) |
| `ha-dashboard-de.yaml` | HA dashboard (Deutsch) |
| `data/history.json` | Cached monthly data (auto-created, persisted via volume) |
| `tests/test_login.py` | Login tests against a mock myEKZ (`pytest tests/`) |
| `claude.md` | Full project documentation |

## Home Assistant Setup

### 1. Install apexcharts-card
HACS → Frontend → Search "apexcharts-card" → Install → restart browser

### 2. Exclude array sensors from recorder
Add this to your `configuration.yaml` to prevent large JSON state changes
from bloating the HA database:

```yaml
recorder:
  exclude:
    entities:
      - sensor.ekz_energy_monitor_power_profile
      - sensor.ekz_energy_monitor_daily_history
      - sensor.ekz_energy_monitor_monthly_summary
```

Restart HA after adding this.

### 3. Create the dashboard
Settings → Dashboards → Add Dashboard → open → pencil icon → Raw config editor
→ paste `ha-dashboard.yaml` (EN) or `ha-dashboard-de.yaml` (DE) → Save

## Dashboard Contents

- **Daily KPIs** — consumption, HT, NT at a glance
- **Month/Year Totals** — cumulative kWh from API history
- **Power Profile** — 96-point 15-min area chart
- **Year-over-Year Monthly** — current vs previous year, side by side
- **HT/NT Donut** — year-to-date HT vs NT split
- **Avg Daily by Month** — normalized trend (kWh/day)
- **HT/NT Split + Cumulative** — today's 15-min details
- **Daily History (90 days)** — recent daily bars with HT/NT

## Native HA Energy Dashboard

The collector imports hourly external statistics into Home Assistant via WebSocket,
giving you **hourly resolution** in the built-in Energy Dashboard.

### Prerequisites

1. Set `HA_URL` and `HA_TOKEN` in your `.env` file (see `.env.example`)
   - **Use the IP address** of your HA instance (e.g. `http://192.168.1.100:8123`),
     not `homeassistant.local` — the Docker container must be able to reach HA
   - Create a Long-Lived Access Token: **Profile → Security → Long-Lived Access Tokens**

### Setup

1. Go to **Settings → Dashboards → Energy** → click pencil icon
2. **Remove** any old EKZ sensors (e.g. "EKZ Energy Monitor Meter HT/NT",
   "EKZ Monthly Energy offpeak", or anything with "EKZ" in the name)
3. Under **Electricity grid → Grid consumption**, click **Add consumption**
4. Add **two** entries:
   - `EKZ Meter HT (hourly)` (`ekz_energy:meter_ht`) — Peak (HT) consumption
   - `EKZ Meter NT (hourly)` (`ekz_energy:meter_nt`) — Off-Peak (NT) consumption
5. Save

This gives you **hourly/daily/weekly/monthly/yearly** views with HT/NT split.

> **Note:** EKZ data has a 24-48h delay. The custom apexcharts dashboard provides
> 15-minute detail for the most recent data.

## Configuration Reference

See `.env.example` for all options. Key settings:

| Variable | Default | Description |
|----------|---------|-------------|
| `BACKFILL_FROM` | `2025-01-01` | Start date for historical fetch |
| `API_DELAY_SECONDS` | `2` | Rate limit between API calls |
| `SCHEDULE_HOURS` | `4` | Fetch interval in daemon mode |
| `FETCH_DAYS_BACK` | `2` | Days back for 15-min detail |

## Forcing a Full Re-fetch

Delete the cache and run backfill:
```bash
rm data/history.json
MODE=backfill docker compose run --rm ekz-collector
```

## License

MIT — Based on [wesjdj/ekz-homeassistant-smart-meter](https://github.com/wesjdj/ekz-homeassistant-smart-meter)
