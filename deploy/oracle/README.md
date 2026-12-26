# Oracle Cloud Always Free deployment

Runs the stack on one Ubuntu 24.04 Arm64 VM (Ampere A1, up to 2 OCPUs / 12 GB RAM)
with Docker Compose, Lakeland, FL weather from Open-Meteo every 5 minutes, and the
simulated network producer. Caddy is the only public entry point and gets HTTPS
certificates automatically.

| URL | What | Access |
| --- | --- | --- |
| `https://<DOMAIN>/` | Grafana | Anonymous visitors are read-only Viewers. Admin signs in at `/login`. |
| `https://api.<DOMAIN>/health` | API health | Open |
| `https://api.<DOMAIN>/v1/anomalies`, `/v1/incidents`, `/v1/forecasts` | API reads | Need the `X-API-Key` header |
| anything else on `api.<DOMAIN>` | `POST /v1/detect`, `/docs`, ... | Blocked by Caddy (403) |

The API is on a subdomain because Grafana uses `/api/` on the main domain for its own UI.

Not published publicly: ClickHouse `8123`/`9000` and the API `8080` listen on
`127.0.0.1` only; the OTel Collector `4317`/`4318` and Grafana `3000` are not
published at all and are reachable only inside the Compose network.

## 1. Create the VM

In the Oracle Cloud console, create an instance with **Canonical Ubuntu 24.04**
(aarch64) and shape **VM.Standard.A1.Flex**, 2 OCPUs / 12 GB if capacity allows
(1 OCPU / 6 GB also fits the memory limits below). Add your SSH public key and note
the public IP. If A1 capacity is unavailable, retry later or try another availability
domain.

## 2. Open ports 22, 80, 443

**OCI Security List / Network Security Group:** add ingress rules for TCP 22, 80, and 443
from `0.0.0.0/0` (keep 22 if you restrict SSH by source).

**Host firewall:** Oracle's Ubuntu images ship iptables rules that reject inbound
traffic other than SSH, so 80/443 stay blocked until you allow them:

```bash
sudo iptables -I INPUT 1 -p tcp -m state --state NEW --dport 80 -j ACCEPT
sudo iptables -I INPUT 1 -p tcp -m state --state NEW --dport 443 -j ACCEPT
sudo netfilter-persistent save
sudo iptables -L INPUT -n --line-numbers   # both ACCEPT rules must appear above the REJECT rule
```

If you enable UFW instead, allow `OpenSSH`, `80/tcp`, and `443/tcp`. Note that
Docker-published ports are not filtered by UFW rules on the INPUT chain; the OCI
security list remains the main boundary, which is why only Caddy publishes public ports.

## 3. Install Docker and Compose

```bash
sudo apt-get update
sudo apt-get install -y ca-certificates curl git
sudo install -m 0755 -d /etc/apt/keyrings
sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
sudo chmod a+r /etc/apt/keyrings/docker.asc
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo $VERSION_CODENAME) stable" | sudo tee /etc/apt/sources.list.d/docker.list > /dev/null
sudo apt-get update
sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
sudo usermod -aG docker $USER   # log out and back in
docker compose version         # needs v2.24 or newer
```

## 4. DNS

Create two `A` records pointing at the VM's public IP:

- `<DOMAIN>`, for example `monitor.example.com`
- `api.<DOMAIN>`, for example `api.monitor.example.com`

Wait until both resolve (`dig +short <DOMAIN>`) before starting Caddy, otherwise
certificate issuance fails and is retried.

## 5. Configure and start

```bash
git clone https://github.com/whoustondev/otel-clickhouse-anomaly.git
cd otel-clickhouse-anomaly
git checkout feat/prod-lakeland-weather   # until this branch is merged

cp .env.prod.example .env.prod
chmod 600 .env.prod
openssl rand -hex 24   # once for each of CLICKHOUSE_PASSWORD, API_KEY, GF_SECURITY_ADMIN_PASSWORD
nano .env.prod         # set DOMAIN and the three secrets

docker compose --env-file .env.prod -f docker-compose.yml -f docker-compose.prod.yml up -d --build
docker compose --env-file .env.prod -f docker-compose.yml -f docker-compose.prod.yml ps
```

`weather-producer` starts automatically here. The simulated `producer` also starts.

## 6. Verify

```bash
C="docker compose --env-file .env.prod -f docker-compose.yml -f docker-compose.prod.yml"

$C logs --tail 20 weather-producer
# expect: Emitted 3 weather points (open-meteo): {...}
# "(simulated-fallback)" means Open-Meteo could not be reached from the VM.

$C exec -T clickhouse clickhouse-client --user default --password "$(grep '^CLICKHOUSE_PASSWORD=' .env.prod | cut -d= -f2-)" \
  --query "SELECT MetricName, Attributes['source'], count(), max(TimeUnix) FROM otel.otel_metrics_gauge WHERE startsWith(MetricName, 'weather.') GROUP BY 1, 2"

$C exec -T clickhouse clickhouse-client --user default --password "$(grep '^CLICKHOUSE_PASSWORD=' .env.prod | cut -d= -f2-)" \
  --query "SELECT name, engine_full FROM system.tables WHERE database = 'otel' FORMAT Vertical"   # TTLs

curl -fsS https://api.<DOMAIN>/health
curl -s -o /dev/null -w '%{http_code}\n' https://api.<DOMAIN>/v1/anomalies          # 401 without key
curl -fsS -H "X-API-Key: <API_KEY>" "https://api.<DOMAIN>/v1/anomalies?limit=5"
curl -s -o /dev/null -w '%{http_code}\n' -X POST https://api.<DOMAIN>/v1/detect      # 403
curl -sI https://<DOMAIN>/ | head -1
```

In Grafana, open **Lakeland, FL Weather — Open-Meteo** (folder *Anomaly Detection*).
The existing **Network Telemetry** dashboard also has a *Weather context* row at the bottom.

## Retention

Raw OTLP metrics: 30 days. `forecasts`, `anomalies`, `correlated_incidents`,
`model_evaluation`: 90 days. For a volume created before these TTLs existed, run
`clickhouse/migrations/002_retention_ttl.sql` once (see `clickhouse/migrations/README.md`).

## Memory

Container limits in `docker-compose.prod.yml`: ClickHouse 4 GiB, detector 1 GiB,
collector 768 MiB, Grafana 512 MiB, API 512 MiB, each producer 256 MiB, Caddy 128 MiB
(about 7.4 GiB if every container hit its cap at once). ClickHouse is also capped at
60% of its container memory by `deploy/oracle/clickhouse-memory.xml`. On a 6 GB VM,
lower the ClickHouse `mem_limit` to `2500m` and the detector to `768m`.

## Weather only

Edit `docker-compose.prod.yml` and uncomment `profiles: ["network"]` under
`producer`, then:

```bash
$C up -d --remove-orphans
$C stop producer && $C rm -f producer
```

The detector then has no network series to score, but it still scores the live
weather series, which keeps arriving and shows on the Lakeland dashboard.

## Updating

```bash
git pull
$C up -d --build
```

## Notes

- The detector scores `network.device.*` and live `weather.*` metrics
  (`DETECTOR_SCORE_WEATHER=true` by default; set it to `false` in `.env.prod` for
  network only). Weather rows use `device_id = weather-lakeland-fl` and
  `site = lakeland-fl`, the attributes the weather producer emits.
- The simulated producer runs `--mode both`: every time its container starts it
  backfills 6 hours of simulated history again.
- Grafana downloads the ClickHouse datasource plugin on first start, so the VM needs
  outbound internet access (as do Open-Meteo polling and Let's Encrypt).

## Weather anomaly scoring

- **Metrics:** every live `weather.*` gauge: `weather.temperature_c`,
  `weather.humidity_pct`, `weather.wind_speed_kmh`, `weather.pressure_hpa`,
  `weather.precipitation_mm`, `weather.feels_like_c`, `weather.uv_index`, and
  `weather.wind_gusts_kmh` if it is present. The live poller emits the first seven
  in one Open-Meteo request per poll.
- **Entity:** `device.id = weather-<site>`, so Lakeland is `weather-lakeland-fl`.
  Query the API with `device_id=weather-lakeland-fl`.
- **Cadence and lookback:** live weather arrives every 300 s, versus 15 s for the
  simulated network stream. Series are bucketed by minute, so each weather bucket is
  normally one reading. The default lookback of 360 minutes holds about 72 weather
  readings. The statistical model needs 12 readings before it scores a series, which
  is about 1 hour of weather, and its rolling baseline uses up to the last 30
  readings (about 2.5 hours). 360 minutes is enough; no separate weather lookback is
  needed.
- **Backfill:** hourly history rows (`source=open-meteo-hourly` and
  `open-meteo-hourly-interpolated`) are excluded so they do not change the spacing of
  the live series. `simulated-fallback` readings are scored if Open-Meteo fails.
- **Correlation:** anomalies are grouped by `device_id`, and weather anomalies are
  only grouped with other weather anomalies. A weather incident needs two different
  weather metrics within the correlation window (300 s by default). Because weather
  readings are 5 minutes apart, two weather metrics flag together only when they are
  anomalous in the same poll or in neighboring polls. Weather incidents never include
  network metrics, and their summaries do not use the network cause wording.
- **Diurnal caveat:** the baseline is a rolling median of recent readings, not a
  time-of-day model. The normal day/night swing widens the expected band, so gradual
  daily changes are usually not flagged, and a moderate abrupt jump can also fall
  inside that wide band. Treat weather anomalies as "unusual compared with the last
  few hours", not as a seasonal weather model.
- **Dashboard:** **Lakeland, FL Weather — Open-Meteo** has a weather-anomaly section
  with the baseline, expected band, anomaly markers, and a recent-anomaly table.
