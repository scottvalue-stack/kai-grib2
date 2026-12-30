#!/usr/bin/env python3
"""
Kai NOAA GRIB2 Cache Builder (Zero-Rate-Limit Pipeline)
-------------------------------------------------------
Downloads byte-ranged NOAA GFS-Wave (0.25 deg) and GFS Atmosphere (0.25 deg)
GRIB2 fields directly from AWS Open Data (noaa-gfs-bdp-pds), builds the exact
kai-cache JSON/cache files expected by api.php and index.html, and uploads a
single compressed bundle to api.php?src=gribpush.

Produces:
  - 4 Globe marine chunks (om-*.cache, 96 h)
  - 4 Globe pressure + 10 m wind chunks (wind-*.cache, 168 h)
  - Hawaii 0.25 deg wave grid (tilegrid.json, 96 h)
  - California 0.25 deg wave grid (tilegrid-ca.json, 96 h)
  - Hawaii 0.25 deg wind grid (windgrid.json, 96 h)
  - 64 spot/buoy 16-day marine forecasts (om-*.cache, 384 h, 3 swell trains + wind wave + SST)
  - grib-status.json (cycle metadata)
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import io
import json
import math
import os
import re
import sys
import tempfile
import time
import zipfile
import zlib
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from typing import Any

import numpy as np
import requests

try:
    import eccodes
except ImportError:  # allowed during offline unit tests that mock decoding
    eccodes = None

S3_BASE = "https://noaa-gfs-bdp-pds.s3.amazonaws.com"
MS_TO_KN = 1.9438444924406

# Must match PAC in index.html & globe_coords() in api.php exactly
PAC_LAT_MIN, PAC_LAT_MAX = -62.0, 62.0
PAC_LON_MIN, PAC_LON_MAX = -230.0, 130.0
PAC_COLS, PAC_ROWS = 56, 20
GLOBE_CHUNK = 300
GLOBE_WIND_DAYS = 7

# Regional 0.25 deg grids (Hawaii & California, 96 hours)
HI_BOX = (17.0, 24.0, -162.0, -153.0, 0.25)
CA_BOX = (32.0, 38.5, -125.5, -117.0, 0.25)

# High-res Main Hawaiian Islands wind box (PacIOOS WRF 6 km primary, NOAA NBM 2.5 km fallback)
# Generous offshore buffer around Kauai/Niihau through Big Island so feathering stays in deep ocean.
HI_HR_BOX = (18.0, 23.2, -161.2, -154.0)
HI_SKY_BOX = (18.82, 22.36, -160.38, -154.72)
WRF_HI_BASE = "https://pae-paha.pacioos.hawaii.edu/erddap/griddap/wrf_hi"
NBM_S3_BASE = "https://noaa-nbm-grib2-pds.s3.amazonaws.com"

# Forecast hours to download via byte-range requests (interpolated to hourly)
WAVE_FHRS = list(range(0, 97, 3)) + list(range(102, 385, 6))  # 81 steps -> 384 h
ATMOS_FHRS = list(range(0, 169, 3))                           # 57 steps -> 168 h

WAVE_FIELDS = {
    "htsgw": ":HTSGW:surface:",
    "dirpw": ":DIRPW:surface:",
    "wvhgt": ":WVHGT:surface:",
    "wvdir": ":WVDIR:surface:",
    "wvper": ":WVPER:surface:",
    "sw1_h": ":SWELL:1 in sequence:",
    "sw1_d": ":SWDIR:1 in sequence:",
    "sw1_p": ":SWPER:1 in sequence:",
    "sw2_h": ":SWELL:2 in sequence:",
    "sw2_d": ":SWDIR:2 in sequence:",
    "sw2_p": ":SWPER:2 in sequence:",
    "sw3_h": ":SWELL:3 in sequence:",
    "sw3_d": ":SWDIR:3 in sequence:",
    "sw3_p": ":SWPER:3 in sequence:",
}

ATMOS_FIELDS = {
    "prmsl": ":PRMSL:mean sea level:",
    "u10": ":UGRD:10 m above ground:",
    "v10": ":VGRD:10 m above ground:",
}

SPOTS = [
    ('Hanalei Bay', '22.2169', '-159.5027'),
    ('Pine Trees', '22.2080', '-159.5100'),
    ('Tunnels (Makua)', '22.2305', '-159.5636'),
    ('Cannons', '22.2256', '-159.5714'),
    ('Lumahaʻi', '22.2196', '-159.5337'),
    ('Kalihiwai', '22.2211', '-159.4262'),
    ('Rock Quarry (Kahili)', '22.2203', '-159.3830'),
    ('Anahola', '22.1476', '-159.3012'),
    ('Flags', '22.1736', '-159.3120'),
    ('Kealia', '22.1040', '-159.2970'),
    ('Cemeteries', '22.0121', '-159.3351'),
    ('Kalapaki', '21.9580', '-159.3500'),
    ("PK's (Prince Kuhio)", '21.8797', '-159.4760'),
    ('Waiohai', '21.8731', '-159.4575'),
    ("Shipwreck's", '21.8741', '-159.4375'),
    ('Pakalas (Infinities)', '21.9200', '-159.6320'),
    ('Polihale', '22.0860', '-159.7630'),
    ('Pipeline / Backdoor', '21.6650', '-158.0530'),
    ('Sunset Beach', '21.6790', '-158.0410'),
    ('Waimea Bay', '21.6420', '-158.0660'),
    ('Haleʻiwa', '21.5960', '-158.1090'),
    ('Makaha', '21.4790', '-158.2210'),
    ('Ala Moana Bowls', '21.2810', '-157.8490'),
    ('Diamond Head (Cliffs)', '21.2550', '-157.8050'),
    ('Windmills', '21.0233', '-156.6259'),
    ('Honolua Bay', '21.0130', '-156.6380'),
    ('Ironwoods', '21.0043', '-156.6591'),
    ('Hoʻokipa', '20.9330', '-156.3580'),
    ('Kahului Harbor', '20.8968', '-156.4760'),
    ('Peʻahi (Jaws)', '20.9430', '-156.3030'),
    ('Māʻalaea', '20.7916', '-156.5075'),
    ('Lahaina Harbor', '20.8720', '-156.6803'),
    ('Lahaina Breakwall', '20.8710', '-156.6790'),
    ('Mala Wharf', '20.8832', '-156.6892'),
    ('Rainbows', '20.9463', '-156.6943'),
    ('Olowalu', '20.8260', '-156.6334'),
    ('Makena (Big Beach)', '20.6285', '-156.4450'),
    ('Little Beach', '20.6342', '-156.4526'),
    ('Dumps', '20.6124', '-156.4389'),
    ('Koki', '20.7288', '-155.9853'),
    ('Hamoa', '20.7189', '-155.9871'),
    ('Honoliʻi', '19.7480', '-155.0880'),
    ('Banyans', '19.5940', '-155.9720'),
    ('Pine Trees (Kohanaiki)', '19.6810', '-156.0410'),
    ('Sunset Cliffs', '32.7192', '-117.2553'),
    ('Blacks Beach', '32.8797', '-117.2528'),
    ('Swamis', '33.0361', '-117.2925'),
    ('Oceanside Pier', '33.1930', '-117.3860'),
    ('Lower Trestles', '33.3819', '-117.5894'),
    ('Salt Creek', '33.4805', '-117.7156'),
    ('The Wedge', '33.5936', '-117.8814'),
    ('Huntington Pier', '33.6553', '-118.0033'),
    ('El Porto', '33.9022', '-118.4200'),
    ('Malibu First Point', '34.0369', '-118.6786'),
    ('C Street', '34.2747', '-119.2947'),
    ('Rincon', '34.3736', '-119.4772'),
    ('Pleasure Point', '36.9578', '-121.9664'),
    ('Steamer Lane', '36.9514', '-122.0264'),
    ('Mavericks', '37.4956', '-122.4997'),
    ('Ocean Beach SF', '37.7594', '-122.5107'),
    ('Buoy 51208 · Hanalei', '22.2850', '-159.5740'),
    ('Buoy 51201 · Waimea Bay', '21.6710', '-158.1180'),
    ('Buoy 51205 · Pauwela', '21.0180', '-156.4250'),
    ('Buoy 51206 · Hilo', '19.7800', '-154.9680'),
]


# ---------- Cache key builders (must match api.php byte-for-byte) ----------

def om_url(lat: str, lon: str, days: int, models: str, parts: str, slim: str = "") -> str:
    if slim == "1":
        return (
            f"https://marine-api.open-meteo.com/v1/marine"
            f"?latitude={lat}&longitude={lon}"
            f"&hourly=wave_height,swell_wave_direction"
            f"&forecast_days={days}&timezone=UTC&cell_selection=sea"
            + (f"&models={models}" if models else "")
        )
    vars_ = "swell_wave_height,swell_wave_direction,swell_wave_period,wind_wave_height"
    if parts == "1":
        vars_ += (
            ",sea_surface_temperature"
            ",wind_wave_direction,wind_wave_period"
            ",secondary_swell_wave_height,secondary_swell_wave_direction,secondary_swell_wave_period"
            ",tertiary_swell_wave_height,tertiary_swell_wave_direction,tertiary_swell_wave_period"
        )
    return (
        f"https://marine-api.open-meteo.com/v1/marine"
        f"?latitude={lat}&longitude={lon}"
        f"&hourly={vars_}"
        f"&forecast_days={days}&timezone=UTC&cell_selection=sea"
        + (f"&models={models}" if models else "")
    )


def wind_url(lat: str, lon: str, days: int, wx: str, press: str, slim: str = "") -> str:
    if slim == "2":
        return (
            f"https://api.open-meteo.com/v1/forecast"
            f"?latitude={lat}&longitude={lon}"
            f"&hourly=pressure_msl,wind_speed_10m,wind_direction_10m"
            f"&wind_speed_unit=kn&forecast_days={days}&timezone=UTC"
        )
    vars_ = "wind_speed_10m,wind_direction_10m" if slim == "1" else "wind_speed_10m,wind_direction_10m,wind_gusts_10m"
    if wx == "1":
        vars_ += ",weather_code,uv_index,temperature_2m,precipitation"
    if press == "1":
        vars_ += ",pressure_msl"
    return (
        f"https://api.open-meteo.com/v1/forecast"
        f"?latitude={lat}&longitude={lon}"
        f"&hourly={vars_}"
        f"&wind_speed_unit=kn&forecast_days={days}&timezone=UTC"
    )


def cache_name(src: str, url: str) -> str:
    return f"{src}-{hashlib.md5(url.encode('utf-8')).hexdigest()}.cache"


def globe_coords() -> tuple[list[str], list[str], np.ndarray, np.ndarray]:
    lats = [PAC_LAT_MIN + (PAC_LAT_MAX - PAC_LAT_MIN) * r / (PAC_ROWS - 1) for r in range(PAC_ROWS)]
    lons = [PAC_LON_MIN + (PAC_LON_MAX - PAC_LON_MIN) * c / (PAC_COLS - 1) for c in range(PAC_COLS)]
    a_lat_s, a_lon_s, a_lat_f, a_lon_f = [], [], [], []
    for r in range(PAC_ROWS):
        for c in range(PAC_COLS):
            wrapped = ((lons[c] + 540.0) % 360.0) - 180.0
            a_lat_s.append(f"{lats[r]:.2f}")
            a_lon_s.append(f"{wrapped:.2f}")
            a_lat_f.append(lats[r])
            a_lon_f.append(wrapped)
    return a_lat_s, a_lon_s, np.asarray(a_lat_f, dtype=np.float64), np.asarray(a_lon_f, dtype=np.float64)


# ---------- AWS S3 / GRIB2 .idx byte-range helpers ----------

def make_session() -> requests.Session:
    s = requests.Session()
    s.headers["User-Agent"] = "kai-grib2-builder/1.0 (hawaiisurfreport.site)"
    adapter = requests.adapters.HTTPAdapter(pool_connections=16, pool_maxsize=16)
    s.mount("https://", adapter)
    s.mount("http://", adapter)
    return s


def http_get_retry(session: requests.Session, url: str, headers: dict[str, str] | None = None,
                   timeout: int = 35, tries: int = 3) -> requests.Response:
    last_err: Exception | None = None
    for attempt in range(tries):
        try:
            r = session.get(url, headers=headers, timeout=timeout)
            if r.status_code in (200, 206):
                return r
            if r.status_code == 404:
                r.raise_for_status()
            last_err = RuntimeError(f"HTTP {r.status_code} for {url}")
        except requests.RequestException as e:
            last_err = e
        if attempt + 1 < tries:
            time.sleep(1.5 * (attempt + 1))
    raise RuntimeError(f"GET failed after {tries} tries: {last_err}")


def wave_s3_url(cycle: datetime, fhr: int) -> str:
    ymd = cycle.strftime("%Y%m%d")
    hh = cycle.strftime("%H")
    return f"{S3_BASE}/gfs.{ymd}/{hh}/wave/gridded/gfswave.t{hh}z.global.0p25.f{fhr:03d}.grib2"


def atmos_s3_url(cycle: datetime, fhr: int) -> str:
    ymd = cycle.strftime("%Y%m%d")
    hh = cycle.strftime("%H")
    return f"{S3_BASE}/gfs.{ymd}/{hh}/atmos/gfs.t{hh}z.pgrb2.0p25.f{fhr:03d}"


def find_latest_cycle(session: requests.Session, max_back: int = 6) -> datetime:
    """Return the newest 00/06/12/18Z cycle whose f384 wave AND f168 atmos files exist."""
    now = datetime.now(timezone.utc)
    # Start from the latest synoptic 6-hour boundary <= now - 3h
    anchor = now - timedelta(hours=3)
    base_hour = (anchor.hour // 6) * 6
    cand = anchor.replace(hour=base_hour, minute=0, second=0, microsecond=0)
    for _ in range(max_back):
        w_idx = wave_s3_url(cand, 384) + ".idx"
        a_idx = atmos_s3_url(cand, 168) + ".idx"
        try:
            rw = session.head(w_idx, timeout=15)
            ra = session.head(a_idx, timeout=15)
            if rw.status_code == 200 and ra.status_code == 200:
                return cand
        except requests.RequestException:
            pass
        cand -= timedelta(hours=6)
    raise RuntimeError("No complete NOAA GFS + GFS-Wave cycle found in the last 36 hours")


def parse_idx(idx_text: str) -> list[dict[str, Any]]:
    """
    Parse an NCEP GRIB2 .idx inventory file into records with exact byte ranges
    and sub-message index (handles multi-part GRIB2 messages like 581.1 / 581.2).
    """
    raw_rows: list[tuple[str, int, str]] = []
    for line in idx_text.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = line.split(":", 2)
        if len(parts) < 3:
            continue
        msg_id, off_s, rest = parts[0], parts[1], parts[2]
        try:
            off = int(off_s)
        except ValueError:
            continue
        raw_rows.append((msg_id, off, rest))

    entries: list[dict[str, Any]] = []
    n = len(raw_rows)
    for i, (msg_id, off, rest) in enumerate(raw_rows):
        # End byte is the next strictly greater byte offset minus 1 (or None = EOF)
        end_byte: int | None = None
        for j in range(i + 1, n):
            if raw_rows[j][1] > off:
                end_byte = raw_rows[j][1] - 1
                break
        sub_idx = 0
        if "." in msg_id:
            try:
                sub_idx = max(0, int(msg_id.split(".", 1)[1]) - 1)
            except ValueError:
                sub_idx = 0
        entries.append({
            "msg_id": msg_id,
            "start": off,
            "end": end_byte,
            "sub_idx": sub_idx,
            "desc": ":" + rest + ":",
        })
    return entries


def decode_grib_range(raw_bytes: bytes, want_subs: set[int]) -> dict[int, tuple[np.ndarray, dict[str, float]]]:
    """Decode one or more sub-messages from a GRIB2 byte slice using ecCodes."""
    if eccodes is None:
        raise RuntimeError("eccodes library is required to decode GRIB2 messages")
    eccodes.codes_grib_multi_support_on()
    out: dict[int, tuple[np.ndarray, dict[str, float]]] = {}
    with tempfile.TemporaryFile() as tf:
        tf.write(raw_bytes)
        tf.seek(0)
        sub = 0
        while True:
            gid = eccodes.codes_grib_new_from_file(tf)
            if gid is None:
                break
            try:
                if sub in want_subs:
                    ni = int(eccodes.codes_get(gid, "Ni"))
                    nj = int(eccodes.codes_get(gid, "Nj"))
                    lat0 = float(eccodes.codes_get(gid, "latitudeOfFirstGridPointInDegrees"))
                    lat1 = float(eccodes.codes_get(gid, "latitudeOfLastGridPointInDegrees"))
                    lon0 = float(eccodes.codes_get(gid, "longitudeOfFirstGridPointInDegrees"))
                    lon1 = float(eccodes.codes_get(gid, "longitudeOfLastGridPointInDegrees"))
                    miss = float(eccodes.codes_get(gid, "missingValue"))
                    vals = eccodes.codes_get_values(gid).astype(np.float32, copy=False)
                    arr = vals.reshape(nj, ni).copy()
                    try:
                        alt_scan = int(eccodes.codes_get(gid, "alternativeRowScanning"))
                    except Exception:
                        alt_scan = 0
                    if alt_scan == 1 and nj >= 2:
                        arr[1::2, :] = arr[1::2, ::-1]
                    # Mask GRIB missingValue & sentinel fill values
                    mask = np.isclose(arr, miss, rtol=1e-5, atol=1e-5) | (np.abs(arr) > 1e10)
                    arr[mask] = np.nan
                    # Normalize rows to ascending latitude (-90 -> +90)
                    if lat0 > lat1:
                        arr = arr[::-1, :]
                        lat0, lat1 = lat1, lat0
                    meta = {
                        "ni": ni, "nj": nj,
                        "lat0": lat0, "lat1": lat1,
                        "lon0": lon0, "lon1": lon1,
                        "dlat": (lat1 - lat0) / max(1, nj - 1),
                        "dlon": (lon1 - lon0) / max(1, ni - 1),
                    }
                    out[sub] = (arr, meta)
            finally:
                eccodes.codes_release(gid)
            sub += 1
            if len(out) == len(want_subs):
                break
    return out


def fetch_grib_fields(session: requests.Session, grib_url: str,
                      wanted: dict[str, str]) -> tuple[dict[str, np.ndarray], dict[str, float]]:
    """Download only the wanted fields from a GRIB2 file using its .idx byte ranges."""
    idx_resp = http_get_retry(session, grib_url + ".idx", timeout=25)
    entries = parse_idx(idx_resp.text)

    # Match each wanted field name -> first matching .idx entry
    matched: dict[str, dict[str, Any]] = {}
    for key, token in wanted.items():
        for e in entries:
            if token in e["desc"]:
                matched[key] = e
                break

    # Group by (start, end) so multi-part messages (e.g. UGRD+VGRD) are fetched once
    ranges: dict[tuple[int, int | None], list[tuple[str, int]]] = {}
    for key, e in matched.items():
        rk = (e["start"], e["end"])
        ranges.setdefault(rk, []).append((key, e["sub_idx"]))

    fields: dict[str, np.ndarray] = {}
    meta_out: dict[str, float] = {}
    for (start, end), items in ranges.items():
        hdr = {"Range": f"bytes={start}-{end}" if end is not None else f"bytes={start}-"}
        resp = http_get_retry(session, grib_url, headers=hdr, timeout=45)
        decoded = decode_grib_range(resp.content, {sub for _, sub in items})
        for key, sub in items:
            if sub in decoded:
                arr, meta = decoded[sub]
                fields[key] = arr
                if not meta_out:
                    meta_out = meta
    return fields, meta_out


# ---------- Spatial sampling & temporal interpolation ----------

def build_sea_index_map(valid_mask: np.ndarray, meta: dict[str, float],
                        lats: np.ndarray, lons: np.ndarray,
                        max_radius: int = 3) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """
    Map target (lat, lon) points onto (row, col) indices of the GRIB2 grid,
    snapping land-masked coastal points to the nearest valid sea cell within
    max_radius grid steps (mirrors Open-Meteo's cell_selection=sea).
    """
    nj, ni = valid_mask.shape
    lat0, dlat = meta["lat0"], meta["dlat"]
    lon0, dlon = meta["lon0"], meta["dlon"]
    n = len(lats)
    rows = np.empty(n, dtype=np.int32)
    cols = np.empty(n, dtype=np.int32)
    ok = np.zeros(n, dtype=bool)

    for i in range(n):
        la = float(lats[i])
        lo = float(lons[i]) % 360.0
        r0 = int(np.clip(round((la - lat0) / dlat), 0, nj - 1))
        c0 = int(round((lo - lon0) / dlon)) % ni
        if valid_mask[r0, c0]:
            rows[i], cols[i], ok[i] = r0, c0, True
            continue
        best = None
        best_d2 = 1e9
        for rad in range(1, max_radius + 1):
            for dr in range(-rad, rad + 1):
                rr = r0 + dr
                if rr < 0 or rr >= nj:
                    continue
                for dc in range(-rad, rad + 1):
                    if max(abs(dr), abs(dc)) != rad:
                        continue
                    cc = (c0 + dc) % ni
                    if valid_mask[rr, cc]:
                        d2 = dr * dr + dc * dc
                        if d2 < best_d2:
                            best_d2 = d2
                            best = (rr, cc)
            if best is not None:
                break
        if best is not None:
            rows[i], cols[i], ok[i] = best[0], best[1], True
        else:
            rows[i], cols[i], ok[i] = r0, c0, False
    return rows, cols, ok


def interp_scalar_hourly(fhrs: np.ndarray, data: np.ndarray, target_hours: np.ndarray) -> np.ndarray:
    """Linearly interpolate a (T_coarse, N) scalar array onto hourly target_hours."""
    n_t = len(target_hours)
    n_p = data.shape[1]
    out = np.full((n_t, n_p), np.nan, dtype=np.float32)
    idx_hi = np.searchsorted(fhrs, target_hours, side="left")
    idx_hi = np.clip(idx_hi, 0, len(fhrs) - 1)
    idx_lo = np.maximum(0, idx_hi - 1)
    for k, th in enumerate(target_hours):
        i0, i1 = int(idx_lo[k]), int(idx_hi[k])
        if i0 == i1 or fhrs[i1] == fhrs[i0]:
            out[k] = data[i1]
        else:
            w = float(th - fhrs[i0]) / float(fhrs[i1] - fhrs[i0])
            v0, v1 = data[i0], data[i1]
            both = ~np.isnan(v0) & ~np.isnan(v1)
            only0 = ~np.isnan(v0) & np.isnan(v1)
            only1 = np.isnan(v0) & ~np.isnan(v1)
            out[k, both] = v0[both] * (1.0 - w) + v1[both] * w
            out[k, only0] = v0[only0]
            out[k, only1] = v1[only1]
    return out


def interp_angle_hourly(fhrs: np.ndarray, deg: np.ndarray, target_hours: np.ndarray) -> np.ndarray:
    """Circularly interpolate meteorological bearings (degrees) onto hourly target_hours."""
    rad = np.deg2rad(deg)
    sin_i = interp_scalar_hourly(fhrs, np.sin(rad), target_hours)
    cos_i = interp_scalar_hourly(fhrs, np.cos(rad), target_hours)
    mag = np.hypot(sin_i, cos_i)
    ang = (np.rad2deg(np.arctan2(sin_i, cos_i)) + 360.0) % 360.0
    ang[mag < 1e-4] = np.nan
    return ang.astype(np.float32)


def to_list_round(arr: np.ndarray, ndigits: int = 2) -> list[float | None]:
    out: list[float | None] = []
    for v in arr:
        fv = float(v)
        out.append(None if math.isnan(fv) else round(fv, ndigits))
    return out


def box_axes(box: tuple[float, float, float, float, float]) -> tuple[list[float], list[float]]:
    la0, la1, lo0, lo1, step = box
    n_la = int(round((la1 - la0) / step)) + 1
    n_lo = int(round((lo1 - lo0) / step)) + 1
    lats = [round(la0 + i * step, 3) for i in range(n_la)]
    lons = [round(lo0 + j * step, 3) for j in range(n_lo)]
    return lats, lons


def slice_box(arr: np.ndarray, meta: dict[str, float],
              lats: list[float], lons: list[float]) -> np.ndarray:
    nj, ni = arr.shape
    r_idx = [int(np.clip(round((la - meta["lat0"]) / meta["dlat"]), 0, nj - 1)) for la in lats]
    c_idx = [int(round(((lo % 360.0) - meta["lon0"]) / meta["dlon"])) % ni for lo in lons]
    sub = arr[np.ix_(r_idx, c_idx)]
    return sub.reshape(-1)




# ---------- High-res Hawaii wind (PacIOOS WRF 6 km primary, NOAA NBM 2.5 km fallback) ----------

def _parse_iso_utc(ts: str) -> datetime:
    s = ts.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    dt = datetime.fromisoformat(s)
    return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def fetch_wrf_hi_wind(session: requests.Session, cycle: datetime, workers: int = 4) -> dict[str, Any] | None:
    """
    Pull PacIOOS WRF-ARW Hawaii (~6 km, 0.055 x 0.06 deg) 10 m Uwind/Vwind over
    the Main Hawaiian Islands at 3-hourly steps out to 96 h.
    Resolves island terrain shadows, channel acceleration, and Kauai lee vortices.
    """
    print("Fetching high-res Hawaii wind: PacIOOS WRF 6 km (wrf_hi)...", flush=True)
    lat_min, lat_max, lon_min, lon_max = HI_HR_BOX

    # 1. Fetch spatial axes & recent time axis so we use exact index bounds
    r_ax = http_get_retry(
        session,
        f"{WRF_HI_BASE}.json?latitude%5B0:1:last%5D,longitude%5B0:1:last%5D",
        timeout=30,
        tries=2,
    )
    ax_j = r_ax.json()
    ax_cols = ax_j["table"]["columnNames"]
    li = ax_cols.index("latitude") if "latitude" in ax_cols else -1
    oi = ax_cols.index("longitude") if "longitude" in ax_cols else -1
    raw_lats = sorted({float(row[li]) for row in ax_j["table"]["rows"] if li >= 0 and row[li] is not None})
    raw_lons = sorted({float(row[oi]) for row in ax_j["table"]["rows"] if oi >= 0 and row[oi] is not None})
    if len(raw_lats) < 20 or len(raw_lons) < 20:
        raise RuntimeError("wrf_hi axes incomplete")

    # Normalize longitude convention (ERDDAP wrf_hi uses -164.47..-151.75, guard for 0..360 too)
    lon_360 = raw_lons[0] > 0.0
    q_lon_min = (lon_min + 360.0) if lon_360 else lon_min
    q_lon_max = (lon_max + 360.0) if lon_360 else lon_max

    lat_idxs = [i for i, la in enumerate(raw_lats) if lat_min - 0.03 <= la <= lat_max + 0.03]
    lon_idxs = [i for i, lo in enumerate(raw_lons) if q_lon_min - 0.03 <= lo <= q_lon_max + 0.03]
    if len(lat_idxs) < 20 or len(lon_idxs) < 20:
        raise RuntimeError("wrf_hi box outside dataset extent")
    i0, i1 = lat_idxs[0], lat_idxs[-1]
    j0, j1 = lon_idxs[0], lon_idxs[-1]
    sub_lats = [round(raw_lats[i], 4) for i in range(i0, i1 + 1)]
    sub_lons = [round(((raw_lons[j] + 540.0) % 360.0) - 180.0, 4) for j in range(j0, j1 + 1)]
    n_lat, n_lon = len(sub_lats), len(sub_lons)
    n_cells = n_lat * n_lon

    r_t = http_get_retry(
        session,
        f"{WRF_HI_BASE}.json?time%5Blast-240:1:last%5D",
        timeout=30,
        tries=2,
    )
    t_j = r_t.json()
    t_col = t_j["table"]["columnNames"].index("time")
    avail_times: list[tuple[datetime, str]] = []
    for row in t_j["table"]["rows"]:
        if row[t_col]:
            dt = _parse_iso_utc(str(row[t_col]))
            avail_times.append((dt, dt.strftime("%Y-%m-%dT%H:%M:%SZ")))
    avail_times.sort(key=lambda x: x[0])
    if not avail_times:
        raise RuntimeError("wrf_hi time axis empty")

    # Ensure the run is fresh (reaches at least 36h past now)
    now_utc = datetime.now(timezone.utc)
    if avail_times[-1][0] < now_utc + timedelta(hours=36):
        raise RuntimeError(f"wrf_hi run outdated (ends {avail_times[-1][1]})")

    # Select 3-hourly timestamps from cycle through cycle + 96h
    t_start = cycle - timedelta(hours=1)
    t_end = cycle + timedelta(hours=97)
    picked: list[tuple[datetime, str]] = []
    seen_h: set[str] = set()
    for dt, iso in avail_times:
        if dt < t_start or dt > t_end:
            continue
        if dt.hour % 3 != 0 or dt.minute != 0:
            continue
        hk = dt.strftime("%Y-%m-%dT%H:00")
        if hk not in seen_h:
            seen_h.add(hk)
            picked.append((dt, iso))
    if len(picked) < 16:
        raise RuntimeError(f"wrf_hi only had {len(picked)} 3-hourly steps in window")

    # 2. Fetch each 3-hourly slice via compact headerless CSV (.csv0)
    def fetch_slice(idx: int, iso: str) -> tuple[int, list[float | None], list[float | None]]:
        s = make_session()
        dim = f"%5B({iso})%5D%5B{i0}:1:{i1}%5D%5B{j0}:1:{j1}%5D"
        url = f"{WRF_HI_BASE}.csv0?Uwind{dim},Vwind{dim}"
        resp = http_get_retry(s, url, timeout=45, tries=2)
        ws_arr = np.full(n_cells, np.nan, dtype=np.float32)
        wd_arr = np.full(n_cells, np.nan, dtype=np.float32)
        # Rows arrive in canonical (latitude, longitude) order
        pos = 0
        for line in resp.text.splitlines():
            if not line:
                continue
            parts = line.split(",")
            if len(parts) < 5:
                continue
            if pos >= n_cells:
                break
            u_s, v_s = parts[3], parts[4]
            if u_s != "NaN" and v_s != "NaN" and u_s != "" and v_s != "":
                try:
                    u = float(u_s)
                    v = float(v_s)
                    if not (math.isnan(u) or math.isnan(v)):
                        ws_arr[pos] = math.hypot(u, v) * MS_TO_KN
                        wd_arr[pos] = (math.degrees(math.atan2(-u, -v)) + 360.0) % 360.0
                except ValueError:
                    pass
            pos += 1
        if pos < int(n_cells * 0.9):
            raise RuntimeError(f"wrf_hi slice {iso} short ({pos}/{n_cells})")
        return idx, to_list_round(ws_arr, 1), to_list_round(wd_arr, 0)

    n_steps = len(picked)
    ws_steps: list[list[float | None] | None] = [None] * n_steps
    wd_steps: list[list[float | None] | None] = [None] * n_steps
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(fetch_slice, idx, iso) for idx, (_, iso) in enumerate(picked)]
        done = 0
        for fut in as_completed(futs):
            idx, ws_l, wd_l = fut.result()
            ws_steps[idx] = ws_l
            wd_steps[idx] = wd_l
            done += 1
            if done % 10 == 0 or done == n_steps:
                print(f"  PacIOOS WRF 6 km: {done}/{n_steps} steps", flush=True)

    times_out = [dt.strftime("%Y-%m-%dT%H:00") for dt, _ in picked]
    print(f"  PacIOOS WRF 6 km ready: {n_lat}x{n_lon} ({n_cells} pts), {n_steps} 3-hourly steps", flush=True)
    return {
        "layout": "time",
        "step_h": 3,
        "lats": sub_lats,
        "lons": sub_lons,
        "times": times_out,
        "ws": ws_steps,
        "wd": wd_steps,
        "built": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source": "PacIOOS WRF 6 km",
    }


def _nbm_hi_url(cycle: datetime, fhr: int) -> str:
    ymd = cycle.strftime("%Y%m%d")
    hh = cycle.strftime("%H")
    return f"{NBM_S3_BASE}/blend.{ymd}/{hh}/core/blend.t{hh}z.core.f{fhr:03d}.hi.grib2"


def _find_latest_nbm_hi_cycle(session: requests.Session, max_back: int = 8) -> datetime:
    now = datetime.now(timezone.utc)
    cand = (now - timedelta(hours=2)).replace(minute=0, second=0, microsecond=0)
    # Prefer 3-hourly synoptic cycles (00, 03, 06, ...) so f003..f096 align on 3h boundaries
    cand = cand.replace(hour=(cand.hour // 3) * 3)
    for _ in range(max_back):
        try:
            r1 = session.head(_nbm_hi_url(cand, 3) + ".idx", timeout=15)
            r2 = session.head(_nbm_hi_url(cand, 96) + ".idx", timeout=15)
            if r1.status_code == 200 and r2.status_code == 200:
                return cand
        except requests.RequestException:
            pass
        cand -= timedelta(hours=3)
    raise RuntimeError("No complete NOAA NBM Hawaii cycle found")


def _unsnake_2d(arr: np.ndarray, alt_scan: int) -> np.ndarray:
    """Undo GRIB2 boustrophedon (alternativeRowScanning=1, e.g. scanningMode=80) row reversal."""
    if alt_scan == 1 and arr.ndim == 2 and arr.shape[0] >= 2:
        arr = arr.copy()
        arr[1::2, :] = arr[1::2, ::-1]
    return arr


def _decode_nbm_values(
    raw_bytes: bytes, want_subs: set[int], with_coords: bool = False
) -> dict[int, tuple[np.ndarray, np.ndarray | None, np.ndarray | None, dict[str, Any]]]:
    """
    Decode NBM GRIB2 sub-messages into canonical 2D (Nj, Ni) arrays with
    alternativeRowScanning (boustrophedon / snake scan, scanningMode=80) undone
    so values and coordinates always share consistent West-to-East row order.
    """
    if eccodes is None:
        raise RuntimeError("eccodes required for NBM decoding")
    eccodes.codes_grib_multi_support_on()
    out: dict[int, tuple[np.ndarray, np.ndarray | None, np.ndarray | None, dict[str, Any]]] = {}
    with tempfile.TemporaryFile() as tf:
        tf.write(raw_bytes)
        tf.seek(0)
        sub = 0
        while True:
            gid = eccodes.codes_grib_new_from_file(tf)
            if gid is None:
                break
            try:
                if sub in want_subs:
                    ni = int(eccodes.codes_get(gid, "Ni"))
                    nj = int(eccodes.codes_get(gid, "Nj"))
                    try:
                        sm = int(eccodes.codes_get(gid, "scanningMode"))
                    except Exception:
                        sm = 0
                    try:
                        alt_scan = int(eccodes.codes_get(gid, "alternativeRowScanning"))
                    except Exception:
                        alt_scan = 1 if (sm & 16) else 0
                    miss = float(eccodes.codes_get(gid, "missingValue"))
                    vals = eccodes.codes_get_values(gid).astype(np.float32, copy=False).copy()
                    mask = np.isclose(vals, miss, rtol=1e-5, atol=1e-5) | (np.abs(vals) > 1e10)
                    vals[mask] = np.nan
                    vals_2d = vals.reshape(nj, ni)
                    if alt_scan == 1:
                        vals_2d = _unsnake_2d(vals_2d, 1)

                    lats_2d = None
                    lons_2d = None
                    coords_snaked = False
                    if with_coords:
                        lats_2d = eccodes.codes_get_array(gid, "latitudes").astype(np.float64).reshape(nj, ni)
                        lons_2d = eccodes.codes_get_array(gid, "longitudes").astype(np.float64).reshape(nj, ni)
                        lons_w = ((lons_2d + 540.0) % 360.0) - 180.0
                        # ecCodes' Mercator geoiterator returns non-snaked W->E rows even when
                        # scanningMode=80 snakes the data values; check row direction explicitly
                        # so we stay aligned on both current and future ecCodes versions.
                        if alt_scan == 1 and nj >= 2 and ni >= 2:
                            r0_dir = float(lons_w[0, -1] - lons_w[0, 0])
                            r1_dir = float(lons_w[1, -1] - lons_w[1, 0])
                            if r0_dir * r1_dir < 0.0:
                                coords_snaked = True
                                lats_2d = _unsnake_2d(lats_2d, 1)
                                lons_2d = _unsnake_2d(lons_2d, 1)

                    meta = {
                        "ni": ni, "nj": nj,
                        "scanningMode": sm,
                        "alt_scan": alt_scan,
                        "coords_snaked": coords_snaked,
                    }
                    out[sub] = (vals_2d, lats_2d, lons_2d, meta)
            finally:
                eccodes.codes_release(gid)
            sub += 1
            if len(out) == len(want_subs):
                break
    return out


def _fetch_nbm_step(
    session: requests.Session, url: str, with_coords: bool = False
) -> tuple[np.ndarray, np.ndarray, np.ndarray | None, np.ndarray | None, dict[str, Any]]:
    idx_resp = http_get_retry(session, url + ".idx", timeout=25)
    entries = parse_idx(idx_resp.text)
    wanted = {"wind": ":WIND:10 m above ground:", "wdir": ":WDIR:10 m above ground:"}
    matched: dict[str, dict[str, Any]] = {}
    for key, token in wanted.items():
        for e in entries:
            desc = e["desc"]
            if token in desc and ":std dev:" not in desc and ":prob " not in desc:
                matched[key] = e
                break
    if "wind" not in matched or "wdir" not in matched:
        raise RuntimeError(f"NBM missing WIND/WDIR in {url}")

    ranges: dict[tuple[int, int | None], list[tuple[str, int]]] = {}
    for key, e in matched.items():
        ranges.setdefault((e["start"], e["end"]), []).append((key, e["sub_idx"]))

    got: dict[str, np.ndarray] = {}
    lats_out, lons_out = None, None
    meta_out: dict[str, Any] = {}
    for (start, end), items in ranges.items():
        hdr = {"Range": f"bytes={start}-{end}" if end is not None else f"bytes={start}-"}
        resp = http_get_retry(session, url, headers=hdr, timeout=45)
        dec = _decode_nbm_values(resp.content, {sub for _, sub in items}, with_coords=(with_coords and lats_out is None))
        for key, sub in items:
            if sub in dec:
                vals, la, lo, meta = dec[sub]
                got[key] = vals
                if not meta_out:
                    meta_out = meta
                if la is not None and lats_out is None:
                    lats_out, lons_out = la, lo
                    meta_out = meta
    return got["wind"], got["wdir"], lats_out, lons_out, meta_out


def _build_nbm_resampler(
    lats_2d: np.ndarray, lons_2d: np.ndarray, t_lats: list[float], t_lons: list[float]
):
    """
    Build a fast resampler from canonical (Nj, Ni) NBM grids to target (t_lats, t_lons).
    Uses bilinear (u, v) vector interpolation on rectilinear Mercator grids (eliminates
    aliasing and 359->0 deg wrap glitches), with automatic nearest-neighbor fallback.
    """
    lons_w_2d = ((lons_2d + 540.0) % 360.0) - 180.0
    t_lat_np = np.asarray(t_lats, dtype=np.float64)
    t_lon_np = np.asarray(t_lons, dtype=np.float64)

    is_rect = (
        float(np.max(np.abs(lats_2d - lats_2d[:, :1]))) < 1e-3
        and float(np.max(np.abs(lons_w_2d - lons_w_2d[:1, :]))) < 1e-3
    )

    if is_rect:
        row_lats = lats_2d[:, 0].copy()
        col_lons = lons_w_2d[0, :].copy()
        flip_j = bool(row_lats[0] > row_lats[-1])
        flip_i = bool(col_lons[0] > col_lons[-1])
        if flip_j:
            row_lats = row_lats[::-1]
        if flip_i:
            col_lons = col_lons[::-1]

        nj, ni = len(row_lats), len(col_lons)
        r1 = np.clip(np.searchsorted(row_lats, t_lat_np, side="right"), 1, nj - 1)
        r0 = r1 - 1
        fy = np.clip((t_lat_np - row_lats[r0]) / np.maximum(1e-9, row_lats[r1] - row_lats[r0]), 0.0, 1.0)

        c1 = np.clip(np.searchsorted(col_lons, t_lon_np, side="right"), 1, ni - 1)
        c0 = c1 - 1
        fx = np.clip((t_lon_np - col_lons[c0]) / np.maximum(1e-9, col_lons[c1] - col_lons[c0]), 0.0, 1.0)

        w00 = ((1.0 - fy)[:, None] * (1.0 - fx)[None, :]).astype(np.float32)
        w01 = ((1.0 - fy)[:, None] * fx[None, :]).astype(np.float32)
        w10 = (fy[:, None] * (1.0 - fx)[None, :]).astype(np.float32)
        w11 = (fy[:, None] * fx[None, :]).astype(np.float32)
        R0, C0 = np.ix_(r0, c0)
        R0b, C1 = np.ix_(r0, c1)
        R1, C0b = np.ix_(r1, c0)
        R1b, C1b = np.ix_(r1, c1)

        def resample_bilinear(w_2d: np.ndarray, d_2d: np.ndarray) -> tuple[list[float | None], list[float | None]]:
            w = w_2d[::-1, :] if flip_j else w_2d
            d = d_2d[::-1, :] if flip_j else d_2d
            if flip_i:
                w = w[:, ::-1]
                d = d[:, ::-1]
            rad = np.deg2rad(d)
            u = -w * np.sin(rad)
            v = -w * np.cos(rad)
            u_acc = np.zeros(w00.shape, dtype=np.float32)
            v_acc = np.zeros(w00.shape, dtype=np.float32)
            wt_sum = np.zeros(w00.shape, dtype=np.float32)
            for rr, cc, wt in ((R0, C0, w00), (R0b, C1, w01), (R1, C0b, w10), (R1b, C1b, w11)):
                uc = u[rr, cc]
                vc = v[rr, cc]
                ok = ~np.isnan(uc) & ~np.isnan(vc)
                w_ok = np.where(ok, wt, 0.0)
                u_acc += np.where(ok, uc * wt, 0.0)
                v_acc += np.where(ok, vc * wt, 0.0)
                wt_sum += w_ok
            valid = wt_sum > 0.25
            u_out = np.where(valid, u_acc / np.maximum(1e-6, wt_sum), np.nan)
            v_out = np.where(valid, v_acc / np.maximum(1e-6, wt_sum), np.nan)
            ws_kn = np.hypot(u_out, v_out) * MS_TO_KN
            wd_deg = (np.rad2deg(np.arctan2(-u_out, -v_out)) + 360.0) % 360.0
            return to_list_round(ws_kn.reshape(-1), 1), to_list_round(wd_deg.reshape(-1), 0)

        return resample_bilinear, "bilinear-uv"

    # Non-rectilinear fallback: nearest neighbor on canonical flattened grid
    src_lats = lats_2d.reshape(-1)
    src_lons_w = lons_w_2d.reshape(-1)
    lat_min, lat_max = float(t_lat_np[0]), float(t_lat_np[-1])
    lon_min, lon_max = float(t_lon_np[0]), float(t_lon_np[-1])
    in_box = (
        (src_lats >= lat_min - 0.2) & (src_lats <= lat_max + 0.2) &
        (src_lons_w >= lon_min - 0.2) & (src_lons_w <= lon_max + 0.2)
    )
    cand_idx = np.nonzero(in_box)[0]
    if len(cand_idx) < 500:
        raise RuntimeError("NBM Hawaii grid did not overlap target box")
    c_lat = src_lats[cand_idx]
    c_lon = src_lons_w[cand_idx]
    n_lat, n_lon = len(t_lats), len(t_lons)
    nn_idx = np.empty(n_lat * n_lon, dtype=np.int32)
    for r, la in enumerate(t_lats):
        band = np.abs(c_lat - la) <= 0.12
        b_idx = cand_idx[band]
        b_la = c_lat[band]
        b_lo = c_lon[band]
        if len(b_idx) == 0:
            b_idx, b_la, b_lo = cand_idx, c_lat, c_lon
        d2 = (b_la[:, None] - la) ** 2 + (b_lo[:, None] - t_lon_np[None, :]) ** 2
        nn_idx[r * n_lon:(r + 1) * n_lon] = b_idx[np.argmin(d2, axis=0)]

    def resample_nn(w_2d: np.ndarray, d_2d: np.ndarray) -> tuple[list[float | None], list[float | None]]:
        return (
            to_list_round(w_2d.reshape(-1)[nn_idx] * MS_TO_KN, 1),
            to_list_round(d_2d.reshape(-1)[nn_idx], 0),
        )

    return resample_nn, "nearest"


def fetch_nbm_hi_wind(session: requests.Session, workers: int = 6) -> dict[str, Any]:
    """
    Fallback high-res Hawaii wind from NOAA National Blend of Models (NBM 2.5 km)
    on AWS Open Data, resampled onto a regular 0.05 deg (~5.5 km) grid over the
    Main Hawaiian Islands at 3-hourly steps out to 96 h.
    """
    print("Fetching fallback high-res Hawaii wind: NOAA NBM 2.5 km (AWS S3)...", flush=True)
    nbm_cycle = _find_latest_nbm_hi_cycle(session)
    print(f"  Using NBM cycle: {nbm_cycle.strftime('%Y-%m-%d %H:%MZ')}", flush=True)
    fhrs = [1] + list(range(3, 97, 3))  # f001 + 3-hourly through f096

    # Target regular grid (0.05 deg ~ 5.5 km)
    lat_min, lat_max, lon_min, lon_max = HI_HR_BOX
    t_lats, t_lons = box_axes((lat_min, lat_max, lon_min, lon_max, 0.05))
    n_lat, n_lon = len(t_lats), len(t_lons)

    # First step with native Mercator lat/lon coordinates to build resampler
    w0, d0, src_lats_2d, src_lons_2d, meta0 = _fetch_nbm_step(
        session, _nbm_hi_url(nbm_cycle, fhrs[0]), with_coords=True
    )
    if src_lats_2d is None or src_lons_2d is None:
        raise RuntimeError("NBM f001 missing coordinates")
    resample_fn, mode_name = _build_nbm_resampler(src_lats_2d, src_lons_2d, t_lats, t_lons)
    print(
        f"  NBM grid: {meta0.get('nj')}x{meta0.get('ni')} "
        f"(scanningMode={meta0.get('scanningMode')}, alt_scan={meta0.get('alt_scan')}, "
        f"coords_snaked={meta0.get('coords_snaked')}, resample={mode_name})",
        flush=True,
    )

    n_steps = len(fhrs)
    ws_steps: list[list[float | None] | None] = [None] * n_steps
    wd_steps: list[list[float | None] | None] = [None] * n_steps
    ws_steps[0], wd_steps[0] = resample_fn(w0, d0)

    def nbm_worker(idx: int, fh: int) -> tuple[int, list[float | None], list[float | None]]:
        s = make_session()
        w, d, _, _, _ = _fetch_nbm_step(s, _nbm_hi_url(nbm_cycle, fh), with_coords=False)
        ws_l, wd_l = resample_fn(w, d)
        return idx, ws_l, wd_l

    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(nbm_worker, i, fh) for i, fh in enumerate(fhrs) if i > 0]
        done = 1
        for fut in as_completed(futs):
            idx, ws_l, wd_l = fut.result()
            ws_steps[idx] = ws_l
            wd_steps[idx] = wd_l
            done += 1
            if done % 10 == 0 or done == n_steps:
                print(f"  NOAA NBM 2.5 km: {done}/{n_steps} steps", flush=True)

    times_out = [(nbm_cycle + timedelta(hours=fh)).strftime("%Y-%m-%dT%H:00") for fh in fhrs]
    print(f"  NOAA NBM 2.5 km ready: {n_lat}x{n_lon}, {n_steps} steps", flush=True)
    return {
        "layout": "time",
        "step_h": 3,
        "lats": t_lats,
        "lons": t_lons,
        "times": times_out,
        "ws": ws_steps,
        "wd": wd_steps,
        "built": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source": "NOAA NBM 2.5 km",
    }


def fetch_hires_hi_wind(session: requests.Session, cycle: datetime, workers: int = 4) -> dict[str, Any] | None:
    try:
        return fetch_wrf_hi_wind(session, cycle, workers=min(4, workers))
    except Exception as e:
        print(f"  PacIOOS WRF 6 km unavailable ({e}); trying NOAA NBM 2.5 km fallback...", flush=True)
    try:
        return fetch_nbm_hi_wind(session, workers=min(6, workers))
    except Exception as e:
        print(f"  NOAA NBM 2.5 km unavailable ({e}); falling back to GFS 0.25 deg.", flush=True)
    return None

def _find_latest_nbm_hi_hourly_cycle(session: requests.Session, max_back: int = 8) -> datetime:
    """Find the newest hourly NBM Hawaii cycle with f001..f018 available."""
    now = datetime.now(timezone.utc)
    cand = (now - timedelta(hours=1)).replace(minute=0, second=0, microsecond=0)
    for _ in range(max_back):
        try:
            r1 = session.head(_nbm_hi_url(cand, 1) + ".idx", timeout=15)
            r2 = session.head(_nbm_hi_url(cand, 18) + ".idx", timeout=15)
            if r1.status_code == 200 and r2.status_code == 200:
                return cand
        except requests.RequestException:
            pass
        cand -= timedelta(hours=1)
    raise RuntimeError("No complete hourly NOAA NBM Hawaii cycle found for skygrid")


def _build_nbm_scalar_resampler(
    lats_2d: np.ndarray, lons_2d: np.ndarray, t_lats: list[float], t_lons: list[float]
):
    """Bilinear scalar resampler from canonical (Nj, Ni) NBM grid to regular (t_lats, t_lons)."""
    lons_w_2d = ((lons_2d + 540.0) % 360.0) - 180.0
    t_lat_np = np.asarray(t_lats, dtype=np.float64)
    t_lon_np = np.asarray(t_lons, dtype=np.float64)

    is_rect = (
        float(np.max(np.abs(lats_2d - lats_2d[:, :1]))) < 1e-3
        and float(np.max(np.abs(lons_w_2d - lons_w_2d[:1, :]))) < 1e-3
    )

    if is_rect:
        row_lats = lats_2d[:, 0].copy()
        col_lons = lons_w_2d[0, :].copy()
        flip_j = bool(row_lats[0] > row_lats[-1])
        flip_i = bool(col_lons[0] > col_lons[-1])
        if flip_j:
            row_lats = row_lats[::-1]
        if flip_i:
            col_lons = col_lons[::-1]

        nj, ni = len(row_lats), len(col_lons)
        r1 = np.clip(np.searchsorted(row_lats, t_lat_np, side="right"), 1, nj - 1)
        r0 = r1 - 1
        fy = np.clip((t_lat_np - row_lats[r0]) / np.maximum(1e-9, row_lats[r1] - row_lats[r0]), 0.0, 1.0)

        c1 = np.clip(np.searchsorted(col_lons, t_lon_np, side="right"), 1, ni - 1)
        c0 = c1 - 1
        fx = np.clip((t_lon_np - col_lons[c0]) / np.maximum(1e-9, col_lons[c1] - col_lons[c0]), 0.0, 1.0)

        w00 = ((1.0 - fy)[:, None] * (1.0 - fx)[None, :]).astype(np.float32)
        w01 = ((1.0 - fy)[:, None] * fx[None, :]).astype(np.float32)
        w10 = (fy[:, None] * (1.0 - fx)[None, :]).astype(np.float32)
        w11 = (fy[:, None] * fx[None, :]).astype(np.float32)
        R0, C0 = np.ix_(r0, c0)
        R0b, C1 = np.ix_(r0, c1)
        R1, C0b = np.ix_(r1, c0)
        R1b, C1b = np.ix_(r1, c1)

        def resample_scalar(arr_2d: np.ndarray) -> np.ndarray:
            a = arr_2d[::-1, :] if flip_j else arr_2d
            if flip_i:
                a = a[:, ::-1]
            acc = np.zeros(w00.shape, dtype=np.float32)
            wt_sum = np.zeros(w00.shape, dtype=np.float32)
            for rr, cc, wt in ((R0, C0, w00), (R0b, C1, w01), (R1, C0b, w10), (R1b, C1b, w11)):
                v = a[rr, cc]
                ok = ~np.isnan(v)
                acc += np.where(ok, v * wt, 0.0)
                wt_sum += np.where(ok, wt, 0.0)
            return np.where(wt_sum > 0.25, acc / np.maximum(1e-6, wt_sum), np.nan).astype(np.float32)

        return resample_scalar, "bilinear"

    # Non-rectilinear nearest-neighbor fallback
    src_lats = lats_2d.reshape(-1)
    src_lons_w = lons_w_2d.reshape(-1)
    lat_min, lat_max = float(t_lat_np[0]), float(t_lat_np[-1])
    lon_min, lon_max = float(t_lon_np[0]), float(t_lon_np[-1])
    in_box = (
        (src_lats >= lat_min - 0.2) & (src_lats <= lat_max + 0.2) &
        (src_lons_w >= lon_min - 0.2) & (src_lons_w <= lon_max + 0.2)
    )
    cand_idx = np.nonzero(in_box)[0]
    c_lat = src_lats[cand_idx]
    c_lon = src_lons_w[cand_idx]
    n_lat, n_lon = len(t_lats), len(t_lons)
    nn_idx = np.empty(n_lat * n_lon, dtype=np.int32)
    for r, la in enumerate(t_lats):
        band = np.abs(c_lat - la) <= 0.12
        b_idx = cand_idx[band] if np.any(band) else cand_idx
        b_la = c_lat[band] if np.any(band) else c_lat
        b_lo = c_lon[band] if np.any(band) else c_lon
        d2 = (b_la[:, None] - la) ** 2 + (b_lo[:, None] - t_lon_np[None, :]) ** 2
        nn_idx[r * n_lon:(r + 1) * n_lon] = b_idx[np.argmin(d2, axis=0)]

    def resample_nn(arr_2d: np.ndarray) -> np.ndarray:
        return arr_2d.reshape(-1)[nn_idx].reshape(n_lat, n_lon).astype(np.float32)

    return resample_nn, "nearest"


def _pack_u8_zlib(arr: np.ndarray, scale: float, lo: float, hi: float) -> str:
    """Quantize a float array into uint8 (255=NaN), zlib-compress, and base64-encode."""
    flat = arr.reshape(-1)
    valid = ~np.isnan(flat)
    q = np.full(flat.shape, 255, dtype=np.uint8)
    if np.any(valid):
        vals = np.clip(np.rint(flat[valid] * scale), lo, hi).astype(np.uint8)
        q[valid] = vals
    return base64.b64encode(zlib.compress(q.tobytes(), level=6)).decode("ascii")


def _fetch_nbm_sky_step(
    session: requests.Session, url: str, with_coords: bool = False
) -> tuple[dict[str, np.ndarray], np.ndarray | None, np.ndarray | None, dict[str, Any]]:
    idx_resp = http_get_retry(session, url + ".idx", timeout=25)
    entries = parse_idx(idx_resp.text)

    matched: dict[str, dict[str, Any]] = {}
    apcp_cands: list[tuple[int, dict[str, Any]]] = []
    pop_cands: list[tuple[int, dict[str, Any]]] = []

    for e in entries:
        desc = e["desc"]
        low = desc.lower()
        is_std = ":std dev:" in low or "ens std dev" in low
        is_prob = ":prob " in low

        if "tcdc" not in matched and ":TCDC:" in desc and not is_std and not is_prob:
            matched["tcdc"] = e
        elif "tmp" not in matched and ":TMP:2 m above ground:" in desc and not is_std and not is_prob and "max" not in low and "min" not in low:
            matched["tmp"] = e
        elif "rh" not in matched and ":RH:2 m above ground:" in desc and not is_std and not is_prob and "max" not in low and "min" not in low:
            matched["rh"] = e
        elif "dpt" not in matched and ":DPT:2 m above ground:" in desc and not is_std and not is_prob:
            matched["dpt"] = e
        elif ":APCP:surface:" in desc and not is_std:
            m_acc = re.search(r":(\d+)-(\d+)\s+hour acc fcst:", desc)
            span = (int(m_acc.group(2)) - int(m_acc.group(1))) if m_acc else 1
            if is_prob:
                if "prob >0.254" in low or "prob >0.25" in low:
                    pop_cands.append((span, e))
            elif m_acc:
                apcp_cands.append((span, e))

    apcp_span = 1
    if apcp_cands:
        apcp_cands.sort(key=lambda x: x[0])
        apcp_span, matched["apcp"] = apcp_cands[0]
    if pop_cands:
        pop_cands.sort(key=lambda x: x[0])
        matched["pop"] = pop_cands[0][1]

    if "tcdc" not in matched:
        raise RuntimeError(f"NBM sky missing TCDC in {url}")

    ranges: dict[tuple[int, int | None], list[tuple[str, int]]] = {}
    for key, e in matched.items():
        ranges.setdefault((e["start"], e["end"]), []).append((key, e["sub_idx"]))

    got: dict[str, np.ndarray] = {}
    lats_out, lons_out = None, None
    meta_out: dict[str, Any] = {}
    for (start, end), items in ranges.items():
        hdr = {"Range": f"bytes={start}-{end}" if end is not None else f"bytes={start}-"}
        resp = http_get_retry(session, url, headers=hdr, timeout=45)
        dec = _decode_nbm_values(resp.content, {sub for _, sub in items}, with_coords=(with_coords and lats_out is None))
        for key, sub in items:
            if sub in dec:
                vals, la, lo, meta = dec[sub]
                if key == "apcp" and apcp_span > 1:
                    vals = vals / float(apcp_span)
                got[key] = vals
                if not meta_out:
                    meta_out = meta
                if la is not None and lats_out is None:
                    lats_out, lons_out = la, lo
                    meta_out = meta
    return got, lats_out, lons_out, meta_out


def fetch_nbm_hi_sky(session: requests.Session, workers: int = 6) -> dict[str, Any]:
    """
    Build Hawaii 6-hour+ hourly sky forecast grid (skygrid.json) from NOAA NBM 2.5 km
    on AWS Open Data (f001..f018, 18 hourly steps so +1h..+6h stays warm across 6h cron gaps).
    Extracts TCDC (cloud %), APCP (1h rain mm), PoP (%), 2m TMP (F), and 2m RH (%).
    """
    print("Fetching Hawaii hourly sky forecast: NOAA NBM 2.5 km (f001..f018)...", flush=True)
    nbm_cycle = _find_latest_nbm_hi_hourly_cycle(session)
    print(f"  Using NBM hourly cycle: {nbm_cycle.strftime('%Y-%m-%d %H:%MZ')}", flush=True)
    fhrs = list(range(1, 19))

    lat_min, lat_max, lon_min, lon_max = HI_SKY_BOX
    n_lat, n_lon = 90, 142
    t_lats = [round(float(x), 4) for x in np.linspace(lat_min, lat_max, n_lat)]
    t_lons = [round(float(x), 4) for x in np.linspace(lon_min, lon_max, n_lon)]

    got0, src_lats_2d, src_lons_2d, meta0 = _fetch_nbm_sky_step(
        session, _nbm_hi_url(nbm_cycle, fhrs[0]), with_coords=True
    )
    if src_lats_2d is None or src_lons_2d is None:
        raise RuntimeError("NBM sky f001 missing coordinates")
    resample_fn, mode_name = _build_nbm_scalar_resampler(src_lats_2d, src_lons_2d, t_lats, t_lons)
    print(
        f"  NBM sky grid: {meta0.get('nj')}x{meta0.get('ni')} -> {n_lat}x{n_lon} "
        f"(scanningMode={meta0.get('scanningMode')}, alt_scan={meta0.get('alt_scan')}, "
        f"fields={sorted(got0.keys())}, resample={mode_name})",
        flush=True,
    )

    def pack_step(got: dict[str, np.ndarray]) -> dict[str, str]:
        cld = resample_fn(got["tcdc"])
        rain = resample_fn(got["apcp"]) if "apcp" in got else np.full((n_lat, n_lon), np.nan, dtype=np.float32)
        pop = resample_fn(got["pop"]) if "pop" in got else np.full((n_lat, n_lon), np.nan, dtype=np.float32)
        tmp_c = (resample_fn(got["tmp"]) - 273.15) if "tmp" in got else None
        tmp_f = (tmp_c * 1.8 + 32.0) if tmp_c is not None else np.full((n_lat, n_lon), np.nan, dtype=np.float32)
        if "rh" in got:
            rh = resample_fn(got["rh"])
        elif tmp_c is not None and "dpt" in got:
            dpt_c = resample_fn(got["dpt"]) - 273.15
            rh = 100.0 * np.exp((17.625 * dpt_c) / (243.04 + dpt_c) - (17.625 * tmp_c) / (243.04 + tmp_c))
        else:
            rh = np.full((n_lat, n_lon), np.nan, dtype=np.float32)
        return {
            "cld": _pack_u8_zlib(cld, 1.0, 0, 100),
            "rain10": _pack_u8_zlib(np.maximum(0.0, rain), 10.0, 0, 254),
            "pop": _pack_u8_zlib(pop, 1.0, 0, 100),
            "tmpf": _pack_u8_zlib(tmp_f, 1.0, 0, 140),
            "rh": _pack_u8_zlib(rh, 1.0, 0, 100),
        }

    n_steps = len(fhrs)
    steps_out: list[dict[str, str] | None] = [None] * n_steps
    steps_out[0] = pack_step(got0)

    def sky_worker(idx: int, fh: int) -> tuple[int, dict[str, str]]:
        s = make_session()
        g, _, _, _ = _fetch_nbm_sky_step(s, _nbm_hi_url(nbm_cycle, fh), with_coords=False)
        return idx, pack_step(g)

    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(sky_worker, i, fh) for i, fh in enumerate(fhrs) if i > 0]
        done = 1
        for fut in as_completed(futs):
            idx, packed = fut.result()
            steps_out[idx] = packed
            done += 1
            if done % 6 == 0 or done == n_steps:
                print(f"  NOAA NBM 2.5 km sky: {done}/{n_steps} hours", flush=True)

    times_out = [(nbm_cycle + timedelta(hours=fh)).strftime("%Y-%m-%dT%H:00") for fh in fhrs]
    return {
        "v": 1,
        "rows": n_lat,
        "cols": n_lon,
        "box": {"latMin": lat_min, "latMax": lat_max, "lonMin": lon_min, "lonMax": lon_max},
        "lats": t_lats,
        "lons": t_lons,
        "times": times_out,
        "cycle": nbm_cycle.strftime("%Y-%m-%dT%H:00Z"),
        "steps": steps_out,
        "built": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source": "NOAA NBM 2.5 km",
    }



def extract_top2_trains(part_dict: dict[str, np.ndarray]) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """
    Given regional partition arrays (T, N) for sw1, sw2, wv, pick at each (t, cell):
      - Train 1 (hs1, dir1, per1): strongest valid wave partition
      - Train 2 (hs2, dir2, per2): strongest remaining partition >= 25 deg from Train 1 and >= 0.25 m
    """
    h_stack = np.stack([part_dict["sw1_h"], part_dict["sw2_h"], part_dict["wvhgt"]], axis=0)
    d_stack = np.stack([part_dict["sw1_d"], part_dict["sw2_d"], part_dict["wvdir"]], axis=0)
    p_stack = np.stack([part_dict["sw1_p"], part_dict["sw2_p"], part_dict["wvper"]], axis=0)

    valid = ~np.isnan(h_stack) & ~np.isnan(d_stack) & (h_stack >= 0.15)
    score = np.where(valid, h_stack, -1.0)
    order = np.argsort(-score, axis=0)  # (3, T, N), descending by height

    t_len, n_pts = h_stack.shape[1], h_stack.shape[2]
    tt = np.arange(t_len)[:, None]
    nn = np.arange(n_pts)[None, :]

    i0, i1, i2 = order[0], order[1], order[2]
    v0 = valid[i0, tt, nn]
    hs1 = np.where(v0, h_stack[i0, tt, nn], np.nan).astype(np.float32)
    dir1 = np.where(v0, d_stack[i0, tt, nn] % 360.0, np.nan).astype(np.float32)
    p0 = p_stack[i0, tt, nn]
    per1 = np.where(v0, np.where(np.isnan(p0), 9.0, p0), np.nan).astype(np.float32)

    hs2 = np.full((t_len, n_pts), np.nan, dtype=np.float32)
    dir2 = np.full((t_len, n_pts), np.nan, dtype=np.float32)
    per2 = np.full((t_len, n_pts), np.nan, dtype=np.float32)

    for cand_idx in (i1, i2):
        vc = valid[cand_idx, tt, nn] & v0 & np.isnan(hs2)
        hc = h_stack[cand_idx, tt, nn]
        dc = d_stack[cand_idx, tt, nn] % 360.0
        pc = p_stack[cand_idx, tt, nn]
        diff = np.abs(((dc - dir1) + 180.0) % 360.0 - 180.0)
        take = vc & (hc >= 0.25) & (diff >= 25.0)
        hs2 = np.where(take, hc, hs2)
        dir2 = np.where(take, dc, dir2)
        per2 = np.where(take, np.where(np.isnan(pc), 8.0, pc), per2)

    return hs1, dir1, per1, hs2, dir2, per2

# ---------- Main pipeline ----------

def build_bundle(out_zip: str, cycle: datetime | None = None, workers: int = 8) -> dict[str, Any]:
    t_start = time.time()
    session = make_session()
    if cycle is None:
        cycle = find_latest_cycle(session)
    print(f"Using NOAA cycle: {cycle.strftime('%Y-%m-%d %H:%MZ')}", flush=True)

    # Precompute target coordinates
    g_lat_s, g_lon_s, g_lat_f, g_lon_f = globe_coords()
    hi_lats, hi_lons = box_axes(HI_BOX)
    ca_lats, ca_lons = box_axes(CA_BOX)
    spot_lats = np.array([float(la) for _, la, _ in SPOTS], dtype=np.float64)
    spot_lons = np.array([float(lo) for _, _, lo in SPOTS], dtype=np.float64)

    # ---- 1. Download & sample GFS-Wave (0..384h) ----
    print(f"Fetching GFS-Wave ({len(WAVE_FHRS)} steps)...", flush=True)
    # Grab f000 first to establish grid metadata & sea mask
    f0_wave, w_meta = fetch_grib_fields(session, wave_s3_url(cycle, 0), WAVE_FIELDS)
    if "htsgw" not in f0_wave:
        raise RuntimeError("GFS-Wave f000 missing HTSGW")
    sea_mask = ~np.isnan(f0_wave["htsgw"])
    g_w_r, g_w_c, g_w_ok = build_sea_index_map(sea_mask, w_meta, g_lat_f, g_lon_f, max_radius=1)
    sp_r, sp_c, sp_ok = build_sea_index_map(sea_mask, w_meta, spot_lats, spot_lons, max_radius=3)

    n_wf = len(WAVE_FHRS)
    n_g = len(g_lat_f)
    n_sp = len(SPOTS)
    n_hi = len(hi_lats) * len(hi_lons)
    n_ca = len(ca_lats) * len(ca_lons)

    # Arrays sized for coarse steps (only 0..96h needed for globe/regional)
    wave96_count = sum(1 for fh in WAVE_FHRS if fh <= 96)
    g_wh = np.full((wave96_count, n_g), np.nan, dtype=np.float32)
    g_wd = np.full((wave96_count, n_g), np.nan, dtype=np.float32)
    hi_wh = np.full((wave96_count, n_hi), np.nan, dtype=np.float32)
    hi_dir = np.full((wave96_count, n_hi), np.nan, dtype=np.float32)
    hi_per = np.full((wave96_count, n_hi), np.nan, dtype=np.float32)
    ca_wh = np.full((wave96_count, n_ca), np.nan, dtype=np.float32)
    ca_dir = np.full((wave96_count, n_ca), np.nan, dtype=np.float32)
    ca_per = np.full((wave96_count, n_ca), np.nan, dtype=np.float32)
    part_keys = ("sw1_h", "sw1_d", "sw1_p", "sw2_h", "sw2_d", "sw2_p", "wvhgt", "wvdir", "wvper")
    hi_parts = {k: np.full((wave96_count, n_hi), np.nan, dtype=np.float32) for k in part_keys}
    ca_parts = {k: np.full((wave96_count, n_ca), np.nan, dtype=np.float32) for k in part_keys}

    spot_wave_keys = list(WAVE_FIELDS.keys())
    sp_data = {k: np.full((n_wf, n_sp), np.nan, dtype=np.float32) for k in spot_wave_keys}

    def store_wave(idx: int, fh: int, fields: dict[str, np.ndarray]) -> None:
        if fh <= 96:
            if "htsgw" in fields:
                vals = fields["htsgw"][g_w_r, g_w_c]
                vals[~g_w_ok] = np.nan
                g_wh[idx] = vals
                hi_wh[idx] = slice_box(fields["htsgw"], w_meta, hi_lats, hi_lons)
                ca_wh[idx] = slice_box(fields["htsgw"], w_meta, ca_lats, ca_lons)
            dkey = "sw1_d" if "sw1_d" in fields else "dirpw"
            if dkey in fields:
                dvals = fields[dkey][g_w_r, g_w_c]
                if "dirpw" in fields and dkey != "dirpw":
                    fallback = fields["dirpw"][g_w_r, g_w_c]
                    dvals = np.where(np.isnan(dvals), fallback, dvals)
                dvals[~g_w_ok] = np.nan
                g_wd[idx] = dvals
                hi_d = slice_box(fields[dkey], w_meta, hi_lats, hi_lons)
                ca_d = slice_box(fields[dkey], w_meta, ca_lats, ca_lons)
                if "dirpw" in fields and dkey != "dirpw":
                    hi_fb = slice_box(fields["dirpw"], w_meta, hi_lats, hi_lons)
                    ca_fb = slice_box(fields["dirpw"], w_meta, ca_lats, ca_lons)
                    hi_d = np.where(np.isnan(hi_d), hi_fb, hi_d)
                    ca_d = np.where(np.isnan(ca_d), ca_fb, ca_d)
                hi_dir[idx] = hi_d
                ca_dir[idx] = ca_d
            pkey = "sw1_p" if "sw1_p" in fields else "wvper"
            if pkey in fields:
                hi_p = slice_box(fields[pkey], w_meta, hi_lats, hi_lons)
                ca_p = slice_box(fields[pkey], w_meta, ca_lats, ca_lons)
                if "wvper" in fields and pkey != "wvper":
                    hi_p = np.where(np.isnan(hi_p), slice_box(fields["wvper"], w_meta, hi_lats, hi_lons), hi_p)
                    ca_p = np.where(np.isnan(ca_p), slice_box(fields["wvper"], w_meta, ca_lats, ca_lons), ca_p)
                hi_per[idx] = hi_p
                ca_per[idx] = ca_p
            for pk in part_keys:
                if pk in fields:
                    hi_parts[pk][idx] = slice_box(fields[pk], w_meta, hi_lats, hi_lons)
                    ca_parts[pk][idx] = slice_box(fields[pk], w_meta, ca_lats, ca_lons)
        for k in spot_wave_keys:
            if k in fields:
                sv = fields[k][sp_r, sp_c]
                sv[~sp_ok] = np.nan
                sp_data[k][idx] = sv

    store_wave(0, 0, f0_wave)

    def wave_worker(idx: int, fh: int) -> tuple[int, int, dict[str, np.ndarray]]:
        s = make_session()
        want = WAVE_FIELDS if fh <= 96 else {
            k: v for k, v in WAVE_FIELDS.items()
        }
        fields, _ = fetch_grib_fields(s, wave_s3_url(cycle, fh), want)
        return idx, fh, fields

    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(wave_worker, i, fh) for i, fh in enumerate(WAVE_FHRS) if i > 0]
        done = 1
        for fut in as_completed(futs):
            idx, fh, fields = fut.result()
            store_wave(idx, fh, fields)
            done += 1
            if done % 20 == 0 or done == n_wf:
                print(f"  GFS-Wave: {done}/{n_wf} steps", flush=True)

    # ---- 2. Download & sample GFS Atmosphere (0..168h + SST at f000) ----
    print(f"Fetching GFS Atmosphere ({len(ATMOS_FHRS)} steps)...", flush=True)
    f0_want = dict(ATMOS_FIELDS)
    f0_want["tmp_sfc"] = ":TMP:surface:"
    f0_atm, a_meta = fetch_grib_fields(session, atmos_s3_url(cycle, 0), f0_want)
    if "prmsl" not in f0_atm or "u10" not in f0_atm or "v10" not in f0_atm:
        raise RuntimeError("GFS Atmos f000 missing PRMSL/UGRD/VGRD")

    # Map globe points onto atmos grid directly (no sea mask needed)
    nj_a, ni_a = f0_atm["prmsl"].shape
    g_a_r = np.clip(np.round((g_lat_f - a_meta["lat0"]) / a_meta["dlat"]).astype(np.int32), 0, nj_a - 1)
    g_a_c = (np.round(((g_lon_f % 360.0) - a_meta["lon0"]) / a_meta["dlon"]).astype(np.int32)) % ni_a

    # SST (Celsius) at the snapped sea coordinates of each surf spot
    spot_sst_c = np.full(n_sp, np.nan, dtype=np.float32)
    if "tmp_sfc" in f0_atm:
        # Snap spots using the same wave sea coordinates projected onto atmos grid
        sp_sea_lat = w_meta["lat0"] + sp_r * w_meta["dlat"]
        sp_sea_lon = w_meta["lon0"] + sp_c * w_meta["dlon"]
        ar = np.clip(np.round((sp_sea_lat - a_meta["lat0"]) / a_meta["dlat"]).astype(np.int32), 0, nj_a - 1)
        ac = (np.round(((sp_sea_lon % 360.0) - a_meta["lon0"]) / a_meta["dlon"]).astype(np.int32)) % ni_a
        spot_sst_c = f0_atm["tmp_sfc"][ar, ac] - 273.15

    n_af = len(ATMOS_FHRS)
    atm96_count = sum(1 for fh in ATMOS_FHRS if fh <= 96)
    g_prmsl = np.full((n_af, n_g), np.nan, dtype=np.float32)
    g_u10 = np.full((n_af, n_g), np.nan, dtype=np.float32)
    g_v10 = np.full((n_af, n_g), np.nan, dtype=np.float32)
    hi_u10 = np.full((atm96_count, n_hi), np.nan, dtype=np.float32)
    hi_v10 = np.full((atm96_count, n_hi), np.nan, dtype=np.float32)
    ca_u10 = np.full((atm96_count, n_ca), np.nan, dtype=np.float32)
    ca_v10 = np.full((atm96_count, n_ca), np.nan, dtype=np.float32)

    def store_atm(idx: int, fh: int, fields: dict[str, np.ndarray]) -> None:
        if "prmsl" in fields:
            g_prmsl[idx] = fields["prmsl"][g_a_r, g_a_c] / 100.0  # Pa -> hPa
        if "u10" in fields and "v10" in fields:
            g_u10[idx] = fields["u10"][g_a_r, g_a_c]
            g_v10[idx] = fields["v10"][g_a_r, g_a_c]
            if fh <= 96:
                hi_u10[idx] = slice_box(fields["u10"], a_meta, hi_lats, hi_lons)
                hi_v10[idx] = slice_box(fields["v10"], a_meta, hi_lats, hi_lons)
                ca_u10[idx] = slice_box(fields["u10"], a_meta, ca_lats, ca_lons)
                ca_v10[idx] = slice_box(fields["v10"], a_meta, ca_lats, ca_lons)

    store_atm(0, 0, f0_atm)

    def atm_worker(idx: int, fh: int) -> tuple[int, int, dict[str, np.ndarray]]:
        s = make_session()
        fields, _ = fetch_grib_fields(s, atmos_s3_url(cycle, fh), ATMOS_FIELDS)
        return idx, fh, fields

    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(atm_worker, i, fh) for i, fh in enumerate(ATMOS_FHRS) if i > 0]
        done = 1
        for fut in as_completed(futs):
            idx, fh, fields = fut.result()
            store_atm(idx, fh, fields)
            done += 1
            if done % 20 == 0 or done == n_af:
                print(f"  GFS-Atmos: {done}/{n_af} steps", flush=True)

    # ---- 3. Interpolate to hourly timelines & serialize exact kai-cache files ----
    print("Interpolating to hourly & packing cache bundle...", flush=True)
    fhrs_w96 = np.array([fh for fh in WAVE_FHRS if fh <= 96], dtype=np.float64)
    fhrs_w384 = np.array(WAVE_FHRS, dtype=np.float64)
    fhrs_a96 = np.array([fh for fh in ATMOS_FHRS if fh <= 96], dtype=np.float64)
    fhrs_a168 = np.array(ATMOS_FHRS, dtype=np.float64)

    hrs_96 = np.arange(0, 96, dtype=np.float64)
    hrs_168 = np.arange(0, 168, dtype=np.float64)
    hrs_384 = np.arange(0, 384, dtype=np.float64)

    times_96 = [(cycle + timedelta(hours=int(h))).strftime("%Y-%m-%dT%H:00") for h in hrs_96]
    times_168 = [(cycle + timedelta(hours=int(h))).strftime("%Y-%m-%dT%H:00") for h in hrs_168]
    times_384 = [(cycle + timedelta(hours=int(h))).strftime("%Y-%m-%dT%H:00") for h in hrs_384]

    # Globe marine (96 h)
    g_wh_h = interp_scalar_hourly(fhrs_w96, g_wh, hrs_96)
    g_wd_h = interp_angle_hourly(fhrs_w96, g_wd, hrs_96)

    # Globe atmos (168 h)
    g_pr_h = interp_scalar_hourly(fhrs_a168, g_prmsl, hrs_168)
    g_u_h = interp_scalar_hourly(fhrs_a168, g_u10, hrs_168)
    g_v_h = interp_scalar_hourly(fhrs_a168, g_v10, hrs_168)
    g_ws_h = np.hypot(g_u_h, g_v_h) * MS_TO_KN
    g_wdir_h = (np.rad2deg(np.arctan2(-g_u_h, -g_v_h)) + 360.0) % 360.0

    # Regional wave grids (3-hourly 0..96 h, 0.25 deg, with primary + secondary swell trains)
    times_w96_3h = [(cycle + timedelta(hours=int(fh))).strftime("%Y-%m-%dT%H:00") for fh in fhrs_w96]
    hi_hs1, hi_dir1, hi_per1, hi_hs2, hi_dir2, hi_per2 = extract_top2_trains(hi_parts)
    ca_hs1, ca_dir1, ca_per1, ca_hs2, ca_dir2, ca_per2 = extract_top2_trains(ca_parts)
    hi_u_h = interp_scalar_hourly(fhrs_a96, hi_u10, hrs_96)
    hi_v_h = interp_scalar_hourly(fhrs_a96, hi_v10, hrs_96)
    hi_ws_h = np.hypot(hi_u_h, hi_v_h) * MS_TO_KN
    hi_wd_h = (np.rad2deg(np.arctan2(-hi_u_h, -hi_v_h)) + 360.0) % 360.0
    ca_u_h = interp_scalar_hourly(fhrs_a96, ca_u10, hrs_96)
    ca_v_h = interp_scalar_hourly(fhrs_a96, ca_v10, hrs_96)
    ca_ws_h = np.hypot(ca_u_h, ca_v_h) * MS_TO_KN
    ca_wd_h = (np.rad2deg(np.arctan2(-ca_u_h, -ca_v_h)) + 360.0) % 360.0

    # Spots marine (384 h)
    sp_h: dict[str, np.ndarray] = {}
    for k in spot_wave_keys:
        if k.endswith("_d") or k in ("dirpw", "wvdir"):
            sp_h[k] = interp_angle_hourly(fhrs_w384, sp_data[k], hrs_384)
        else:
            sp_h[k] = interp_scalar_hourly(fhrs_w384, sp_data[k], hrs_384)

    built_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    file_count = 0

    with zipfile.ZipFile(out_zip, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as zf:
        def write_json(name: str, obj: Any) -> None:
            nonlocal file_count
            zf.writestr(name, json.dumps(obj, separators=(",", ":")))
            file_count += 1

        # A. 4 Globe marine chunks + 4 Globe wind/pressure chunks
        for i0 in range(0, n_g, GLOBE_CHUNK):
            i1 = min(n_g, i0 + GLOBE_CHUNK)
            ls = ",".join(g_lat_s[i0:i1])
            os_ = ",".join(g_lon_s[i0:i1])

            om_chunk = []
            wind_chunk = []
            for idx in range(i0, i1):
                om_chunk.append({
                    "latitude": float(g_lat_s[idx]),
                    "longitude": float(g_lon_s[idx]),
                    "hourly": {
                        "time": times_96,
                        "wave_height": to_list_round(g_wh_h[:, idx], 2),
                        "swell_wave_direction": to_list_round(g_wd_h[:, idx], 0),
                    },
                })
                wind_chunk.append({
                    "latitude": float(g_lat_s[idx]),
                    "longitude": float(g_lon_s[idx]),
                    "hourly": {
                        "time": times_168,
                        "pressure_msl": to_list_round(g_pr_h[:, idx], 1),
                        "wind_speed_10m": to_list_round(g_ws_h[:, idx], 1),
                        "wind_direction_10m": to_list_round(g_wdir_h[:, idx], 0),
                    },
                })
            write_json(cache_name("om", om_url(ls, os_, 4, "", "", "1")), om_chunk)
            write_json(cache_name("wind", wind_url(ls, os_, GLOBE_WIND_DAYS, "", "1", "2")), wind_chunk)

        # B. Regional 0.25 deg grids (Hawaii wave + partitions, CA wave + partitions, Hawaii/CA wind)
        write_json("tilegrid.json", {
            "layout": "time", "step_h": 3,
            "lats": hi_lats, "lons": hi_lons, "times": times_w96_3h,
            "hs":   [to_list_round(hi_wh[i], 2) for i in range(wave96_count)],
            "dir":  [to_list_round(hi_dir[i], 0) for i in range(wave96_count)],
            "per":  [to_list_round(hi_per[i], 1) for i in range(wave96_count)],
            "hs1":  [to_list_round(hi_hs1[i], 2) for i in range(wave96_count)],
            "dir1": [to_list_round(hi_dir1[i], 0) for i in range(wave96_count)],
            "per1": [to_list_round(hi_per1[i], 1) for i in range(wave96_count)],
            "hs2":  [to_list_round(hi_hs2[i], 2) for i in range(wave96_count)],
            "dir2": [to_list_round(hi_dir2[i], 0) for i in range(wave96_count)],
            "per2": [to_list_round(hi_per2[i], 1) for i in range(wave96_count)],
            "built": built_iso, "source": "NOAA GFS-Wave 0.25°",
        })
        write_json("tilegrid-ca.json", {
            "layout": "time", "step_h": 3,
            "lats": ca_lats, "lons": ca_lons, "times": times_w96_3h,
            "hs":   [to_list_round(ca_wh[i], 2) for i in range(wave96_count)],
            "dir":  [to_list_round(ca_dir[i], 0) for i in range(wave96_count)],
            "per":  [to_list_round(ca_per[i], 1) for i in range(wave96_count)],
            "hs1":  [to_list_round(ca_hs1[i], 2) for i in range(wave96_count)],
            "dir1": [to_list_round(ca_dir1[i], 0) for i in range(wave96_count)],
            "per1": [to_list_round(ca_per1[i], 1) for i in range(wave96_count)],
            "hs2":  [to_list_round(ca_hs2[i], 2) for i in range(wave96_count)],
            "dir2": [to_list_round(ca_dir2[i], 0) for i in range(wave96_count)],
            "per2": [to_list_round(ca_per2[i], 1) for i in range(wave96_count)],
            "built": built_iso, "source": "NOAA GFS-Wave 0.25°",
        })
        hi_wind_obj = fetch_hires_hi_wind(session, cycle, workers=workers)
        if hi_wind_obj is None:
            hi_wind_obj = {
                "lats": hi_lats, "lons": hi_lons, "times": times_96,
                "ws": [to_list_round(hi_ws_h[:, j], 1) for j in range(n_hi)],
                "wd": [to_list_round(hi_wd_h[:, j], 0) for j in range(n_hi)],
                "built": built_iso, "source": "NOAA GFS 0.25°",
            }
        write_json("windgrid.json", hi_wind_obj)
        write_json("windgrid-ca.json", {
            "lats": ca_lats, "lons": ca_lons, "times": times_96,
            "ws": [to_list_round(ca_ws_h[:, j], 1) for j in range(n_ca)],
            "wd": [to_list_round(ca_wd_h[:, j], 0) for j in range(n_ca)],
            "built": built_iso, "source": "NOAA GFS GRIB2",
        })
        hi_sky_obj = None
        try:
            hi_sky_obj = fetch_nbm_hi_sky(session, workers=min(6, workers))
            write_json("skygrid.json", hi_sky_obj)
        except Exception as e:
            print(f"  NOAA NBM 2.5 km skygrid skipped ({e})", flush=True)

        # C. All 64 surf spots & buoys (16-day marine forecasts)
        for j, (name, la_s, lo_s) in enumerate(SPOTS):
            sst_val = None if math.isnan(float(spot_sst_c[j])) else round(float(spot_sst_c[j]), 1)
            sst_arr = [sst_val] * len(times_384)
            # Fallback primary swell to total HTSGW if partition 1 is missing
            sw1_h = np.where(np.isnan(sp_h["sw1_h"][:, j]), sp_h["htsgw"][:, j], sp_h["sw1_h"][:, j])
            sw1_d = np.where(np.isnan(sp_h["sw1_d"][:, j]), sp_h["dirpw"][:, j], sp_h["sw1_d"][:, j])
            spot_obj = {
                "latitude": float(la_s),
                "longitude": float(lo_s),
                "hourly": {
                    "time": times_384,
                    "swell_wave_height": to_list_round(sw1_h, 2),
                    "swell_wave_direction": to_list_round(sw1_d, 0),
                    "swell_wave_period": to_list_round(sp_h["sw1_p"][:, j], 1),
                    "wind_wave_height": to_list_round(sp_h["wvhgt"][:, j], 2),
                    "wind_wave_direction": to_list_round(sp_h["wvdir"][:, j], 0),
                    "wind_wave_period": to_list_round(sp_h["wvper"][:, j], 1),
                    "secondary_swell_wave_height": to_list_round(sp_h["sw2_h"][:, j], 2),
                    "secondary_swell_wave_direction": to_list_round(sp_h["sw2_d"][:, j], 0),
                    "secondary_swell_wave_period": to_list_round(sp_h["sw2_p"][:, j], 1),
                    "tertiary_swell_wave_height": to_list_round(sp_h["sw3_h"][:, j], 2),
                    "tertiary_swell_wave_direction": to_list_round(sp_h["sw3_d"][:, j], 0),
                    "tertiary_swell_wave_period": to_list_round(sp_h["sw3_p"][:, j], 1),
                    "sea_surface_temperature": sst_arr,
                },
            }
            write_json(cache_name("om", om_url(la_s, lo_s, 16, "ncep_gfswave025", "1")), spot_obj)

        elapsed = round(time.time() - t_start, 1)
        status = {
            "source": "NOAA AWS Open Data (GFS + GFS-Wave 0.25 deg GRIB2)",
            "cycle": cycle.strftime("%Y-%m-%dT%H:00Z"),
            "built": built_iso,
            "build_sec": elapsed,
            "files": file_count + 1,
            "spots": n_sp,
            "hi_grid": f"{len(hi_lats)}x{len(hi_lons)} (0.25 deg, 96h)",
            "hi_wind_source": hi_wind_obj.get("source", "NOAA GFS 0.25°"),
            "hi_wind_grid": f"{len(hi_wind_obj['lats'])}x{len(hi_wind_obj['lons'])} ({len(hi_wind_obj['times'])} steps)",
            "hi_sky_grid": (
                f"{hi_sky_obj['rows']}x{hi_sky_obj['cols']} ({len(hi_sky_obj['times'])} hourly steps, {hi_sky_obj.get('source', 'NBM')})"
                if hi_sky_obj else "unavailable"
            ),
            "ca_grid": f"{len(ca_lats)}x{len(ca_lons)} (0.25 deg, 96h)",
            "globe_grid": f"{PAC_ROWS}x{PAC_COLS} (96h wave / 168h wind+pressure)",
        }
        write_json("grib-status.json", status)

    size_kb = round(os.path.getsize(out_zip) / 1024, 1)
    print(f"Built {out_zip}: {file_count} files, {size_kb} KB in {elapsed}s", flush=True)
    return status


def push_bundle(zip_path: str, site_url: str, token: str) -> dict[str, Any]:
    endpoint = site_url.rstrip("/") + "/api.php?src=gribpush"
    for attempt in range(3):
        with open(zip_path, "rb") as fh:
            r = requests.post(
                endpoint,
                headers={"X-Kai-Token": token},
                files={"bundle": ("kai-grib-bundle.zip", fh, "application/zip")},
                timeout=90,
            )
        if r.status_code == 200:
            res = r.json()
            print(f"Push succeeded: {res}", flush=True)
            return res
        print(f"Push attempt {attempt + 1} failed: HTTP {r.status_code} {r.text[:250]}", flush=True)
        time.sleep(3 * (attempt + 1))
    raise RuntimeError(f"Push failed after 3 attempts (last HTTP {r.status_code})")


def main() -> None:
    ap = argparse.ArgumentParser(description="Build & push NOAA GRIB2 caches for Kai")
    ap.add_argument("--out", default="kai-grib-bundle.zip", help="Output bundle zip path")
    ap.add_argument("--site", default=os.environ.get("KAI_SITE_URL", "https://hawaiisurfreport.site"))
    ap.add_argument("--token", default=os.environ.get("KAI_PUSH_TOKEN", ""))
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--no-push", action="store_true", help="Build bundle only without uploading")
    args = ap.parse_args()

    build_bundle(args.out, workers=args.workers)
    if not args.no_push:
        if not args.token:
            raise SystemExit("Missing KAI_PUSH_TOKEN (pass --token or set env var, or use --no-push)")
        push_bundle(args.out, args.site, args.token)


if __name__ == "__main__":
    main()
