# Kai Free NOAA GRIB2 Pipeline

Replaces Open-Meteo's rate-limited batch calls with direct, free **NOAA GFS + GFS-Wave 0.25° GRIB2** downloads from AWS Open Data (`noaa-gfs-bdp-pds`), built every 6 hours on GitHub Actions and pushed atomically into Hostinger's `kai-cache/`.

## What this feeds automatically (0 Open-Meteo calls)
- **Globe view + `arrowfield` + `fetchlog` + AI brief synoptic lows:** All 8 Pacific/global chunks (1,120 points — 96 h wave, 168 h pressure + 10 m wind, single NOAA cycle so zero UTC-midnight seams).
- **Hawaiʻi & California regional fields:** Full **0.25°** resolution (`tilegrid.json`, `tilegrid-ca.json`, `windgrid.json`, 96 hours).
- **All 60 surf spots (44 HI + 16 CA) + 4 Hawaiʻi buoys:** 16-day (384 h) marine swell decompositions (3 swell trains + wind wave + SST) with coastal sea-cell snapping.

## 5-Minute Setup

### 1. Upload the updated `api.php` to Hostinger
1. Open `api.php` (included in `kai-grib2-kit.zip`) and replace `'CHANGE_ME_SET_RANDOM_SECRET'` on the `$GRIB_TOKEN` line with any long random string (e.g. 32 random letters/numbers).
2. Upload `api.php` into Hostinger's `public_html/` folder.
3. Visit `https://hawaiisurfreport.site/api.php?src=version` and confirm `gribpush` and `gribstatus` appear in the endpoint list.

### 2. Create a private GitHub repo for the updater
1. Go to GitHub -> **New repository** (e.g. `kai-grib2`, set to **Private** or Public).
2. Upload the contents of the `kai-grib2/` folder (`fetch_grib.py`, `requirements.txt`, `README.md`, and `.github/workflows/grib2.yml`).
   - Make sure `.github/workflows/grib2.yml` stays inside `.github/workflows/`.
3. In your GitHub repo, go to **Settings -> Secrets and variables -> Actions -> New repository secret**:
   - **Name:** `KAI_PUSH_TOKEN`
   - **Secret:** the exact same random string you set for `$GRIB_TOKEN` in `api.php`.

### 3. Test-run it right now
1. Open the **Actions** tab in your GitHub repo -> **Update Kai NOAA GRIB2 Caches** -> click **Run workflow**.
2. Wait ~2 minutes for the green checkmark.
3. Open `https://hawaiisurfreport.site/api.php?src=gribstatus` in your browser—you should see `"ready": true` and the latest NOAA cycle timestamp.

### 4. Turn off the old heavy Hostinger crons
Once `gribstatus` is green, open Hostinger's **Cron Jobs** panel:
- **Disable / delete:** `warmglobe`, `warmtiles`, and `warmwindtiles` (GitHub Actions now owns all three at higher resolution and zero rate limits!).
- **Keep:** `warmswan` (PacIOOS 500 m nearshore), `warm` (now skips the fresh GRIB2 marine files and only refreshes lightweight 1-point spot weather/UV), `fetchlog`, `verify`, and `briefgen` (if you use the AI brief).
