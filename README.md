<p align="center">
  <img src="assets/logo.png" alt="filmfestio" width="160" height="160">
</p>

<h1 align="center">filmfestio</h1>

<p align="center">
  <strong>Film festival movies, as a Stremio / AIOStreams catalog.</strong>
</p>

<p align="center">
  A self-hosted daemon that builds and maintains a catalog of the films screened at
  film festivals, from TMDB premiere data, and serves it as an
  <a href="https://aiostreams.org">AIOStreams</a> / Stremio addon. Browse lineups by
  year and genre, or curate your own shelves.
</p>

<p align="center">
  <a href="https://github.com/slydetector/filmfestio/actions"><img src="https://img.shields.io/github/actions/workflow/status/slydetector/filmfestio/ci.yml?style=for-the-badge&logo=githubactions&label=ci" alt="CI"></a>
  <a href="https://ghcr.io/slydetector/filmfestio"><img src="https://img.shields.io/badge/ghcr.io-filmfestio-blue?style=for-the-badge&logo=docker" alt="Docker image"></a>
</p>

<p align="center">
  <a href="#install"><strong>Install</strong></a> ·
  <a href="#configuration">Configuration</a>
</p>

---

## What it does

Hunting festival lineups usually means jumping between film festival sites, IMDB and
Letterboxd lists. filmfestio keeps one queryable catalog instead: every film with a TMDB
festival-premiere record, indexed by festival, year and type (feature / short), and served
as standard AIOStreams metas. It drops into Stremio or AIOStreams like any other addon,
and you slice it your way.

- **Catalogs** by festival and year, filterable by year and genre.
- **Shelves** you curate: search a term (e.g. `venice film festival`), preview the match,
  name it; it becomes a private shelf with its own install URL.
- **Search** across the festival notes (full-text).
- **A web UI** that shows the daily ingest from TMDB which keeps festival data fresh.

<p align="center">
  <img src="assets/filmfestio_configure.png" alt="filmfestio configure page" width="700">
</p>

<p align="center"><em>The configure page: curate shelves, manage the catalog, and watch the daily ingest.</em></p>

---

## 📦 Install

Docker:

```sh
docker run -d \
  --name filmfestio \
  -p 7000:7000 \
  -v ./data:/data \
  -e TMDB_API_KEY=<your-key> \
  ghcr.io/slydetector/filmfestio:latest
```

Then add `http://<host>:7000/manifest.json` as an addon in AIOStreams (or Stremio). The
first run seeds and crawls TMDB which will take a few hours. Automated daily updates only take a few 
minutes to sync the latest data. Watch it in the web UI at `http://<host>:7000`.

---

## ⚙️ Configuration

All configuration is via environment variables (no config files).

### Common

| Variable | Default | Description |
|----------|---------|-------------|
| `TMDB_API_KEY` | — (**required**) | TMDB v3 API key. |
| `FILMFESTIO_PORT` | `7000` | HTTP port. |
| `FILMFESTIO_HOST` | `0.0.0.0` | Bind host. |
| `FILMFESTIO_BASE_URL` | `http://{host}:{port}` | External base URL (behind a reverse proxy); used for install URLs + the manifest logo. |
| `RUST_LOG` | `filmfestio=debug` | Log level (standard Rust logging). |

### Advanced

Tuning and development knobs; the defaults are fine for most setups.

| Variable | Default | Description |
|----------|---------|-------------|
| `FILMFESTIO_DATA_DIR` | `filmfestio-data/` | Data directory (the SQLite DB lives here). |
| `FILMFESTIO_CATALOG_PAGE_SIZE` | `40` | Catalog items per page; raise to fit a whole festival on one page. |
| `FILMFESTIO_CDC_POST_MIDNIGHT_UTC_DELAY` | `30m` | Daily update fire time: UTC midnight + this delay. |
| `FILMFESTIO_TMDB_RPS_LIMIT` | `38` | TMDB requests-per-second cap. |
| `FILMFESTIO_TMDB_WORKERS` | `24` | Concurrent TMDB fetches. |
| `FILMFESTIO_TMDB_RETRIES` | `5` | Retries per film for 429/5xx/network errors. |
| `FILMFESTIO_TMDB_PROGRESS_INTERVAL_SECS` | `10` | Progress-log interval; `0` disables it. |
| `FILMFESTIO_TMDB_CRAWL_LIMIT` | all | Cap on films crawled per run (dev/testing). |
| `FILMFESTIO_MAX_SEED_RECORDS` | all | Process only the first N seed records (dev/testing). |
| `FILMFESTIO_WRITE_BATCH` | `100` | Max films per SQLite write transaction. |
| `FILMFESTIO_WRITE_BATCH_IDLE_MS` | `5` | Flush a partial write batch after this much idle time. |
| `FILMFESTIO_TMDB_CACHE_URL` | off | Valkey URL for the TMDB response cache; setting it turns the cache on. |
