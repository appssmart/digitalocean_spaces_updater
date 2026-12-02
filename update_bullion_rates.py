#!/usr/bin/env python3
"""Fetch live bullion rates, tickers, news, 78 locations, and 58 FX pairs and
upload both normalized API JSONs and the Spaces static mirror tree so existing
app builds can switch completely to DigitalOcean Spaces via 218.json.

Uses only Python 3 standard library modules (zero pip dependencies).
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
import gzip
import hashlib
import hmac
import html
import json
import math
import os
from pathlib import Path
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import zlib

GRAMS_PER_TROY_OZ = 31.1034768
GRAMS_PER_TOLA = 11.6638
DEFAULT_GOLD_MULTIPLIER = 1.174
DEFAULT_SILVER_MULTIPLIER = 1.215
DEFAULT_IBJA_GOLD_MULTIPLIER = 1.015
DEFAULT_IBJA_SILVER_MULTIPLIER = 1.030

DEFAULT_SPACES_REGION = "sfo3"
DEFAULT_SPACES_BUCKET = "publicassetsdata"
DEFAULT_SPACES_PREFIX = "appy"
DEFAULT_BULLIONS_BASE_URL = "https://bullions.co.in"
DEFAULT_FRANKFURTER_V2_URL = "https://api.frankfurter.dev/v2/rates"
DEFAULT_IBJA_URL = "https://ibjarates.com/"
DEFAULT_YAHOO_CHART_BASE = "https://query1.finance.yahoo.com/v8/finance/chart"
CACHE_CONTROL_FEED = "public, max-age=60, must-revalidate"
CACHE_CONTROL_HEALTH = "public, max-age=60, must-revalidate"
IST_TZ = timezone(timedelta(hours=5, minutes=30))


def _now_ist_stamp() -> str:
    return datetime.now(IST_TZ).strftime("%d %b %Y, %H:%M IST")


def _utc_iso_to_ist_string(now_iso: str) -> str:
    try:
        dt = datetime.strptime(now_iso, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        return dt.astimezone(IST_TZ).strftime("%Y-%m-%d %H:%M:%S IST")
    except Exception:
        return datetime.now(IST_TZ).strftime("%Y-%m-%d %H:%M:%S IST")

AED_USD_PEG = 3.6725
SAR_USD_PEG = 3.75
QAR_USD_PEG = 3.64
OMR_USD_PEG = 0.3845
BHD_USD_PEG = 0.376
NPR_INR_PEG = 1.60

# Country market metadata matching CountryCatalog.java:
# slug -> (place_name, cur_code, cur_sym, cur_word, has_silver, dubai_0_1x_scale, default_retail_mult)
COUNTRY_META: dict[str, tuple[str, str, str, str, bool, bool, float]] = {
    "dubai": ("Dubai", "AED", "د.إ", "dirhams", False, True, 1.05),
    "united-arab-emirates": ("United Arab Emirates", "AED", "د.إ", "dirhams", False, False, 1.05),
    "saudi-arabia": ("Saudi Arabia", "SAR", "﷼", "riyals", False, False, 1.15),
    "kuwait": ("Kuwait", "KWD", "د.ك", "dinars", False, False, 1.03),
    "bahrain": ("Bahrain", "BHD", ".د.ب", "dinars", False, False, 1.10),
    "oman": ("Oman", "OMR", "ر.ع.", "rials", False, False, 1.05),
    "qatar": ("Qatar", "QAR", "ر.ق", "riyals", False, False, 1.05),
    "united-states": ("United States", "USD", "$", "dollars", True, False, 1.00),
    "united-kingdom": ("United Kingdom", "GBP", "£", "pounds", True, False, 1.00),
    "canada": ("Canada", "CAD", "CA$", "dollars", True, False, 1.00),
    "australia": ("Australia", "AUD", "A$", "dollars", True, False, 1.10),
    "singapore": ("Singapore", "SGD", "S$", "dollars", False, False, 1.09),
    "pakistan": ("Pakistan", "PKR", "₨", "rupees", True, False, 1.05),
    "bangladesh": ("Bangladesh", "BDT", "৳", "taka", True, False, 1.08),
    "sri-lanka": ("Sri Lanka", "LKR", "Rs", "rupees", True, False, 1.08),
    "nepal": ("Nepal", "NPR", "रू", "rupees", True, False, 1.12),
}

CURRENCY_SYMBOLS: dict[str, str] = {
    "USD": "$", "EUR": "€", "GBP": "£", "AED": "AED ", "SAR": "SAR ",
    "CAD": "C$", "AUD": "A$", "SGD": "S$", "JPY": "¥", "CHF": "CHF ",
    "QAR": "QAR ", "KWD": "KWD ", "OMR": "OMR ", "BHD": "BHD ", "CNY": "¥",
    "HKD": "HK$", "MYR": "RM ", "IDR": "Rp ", "BND": "B$", "BDT": "৳",
    "NPR": "रू ", "PKR": "₨", "BTN": "Nu.", "LKR": "Rs ", "NZD": "NZ$",
    "BRL": "R$", "MXN": "MX$", "RUB": "₽", "MUR": "₨", "INR": "₹ ",
}

BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/json;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Accept-Encoding": "gzip, deflate",
}

# Deduplicated canonical location slugs matching CountryCatalog.java (16),
# arrays.xml cities_data (30), and arrays.xml states_data (36 entries).
COUNTRY_SLUGS = [
    "dubai",
    "united-arab-emirates",
    "saudi-arabia",
    "kuwait",
    "bahrain",
    "oman",
    "qatar",
    "united-states",
    "united-kingdom",
    "canada",
    "australia",
    "singapore",
    "pakistan",
    "bangladesh",
    "sri-lanka",
    "nepal",
]

CITY_SLUGS = [
    "delhi",
    "mumbai",
    "chennai",
    "kolkata",
    "bangalore",
    "hyderabad",
    "pune",
    "ahmedabad",
    "jaipur",
    "lucknow",
    "surat",
    "bhopal",
    "indore",
    "nagpur",
    "patna",
    "chandigarh",
    "coimbatore",
    "kochi",
    "visakhapatnam",
    "bhubaneswar",
    "guwahati",
    "amritsar",
    "vadodara",
    "rajkot",
    "mysore",
    "thiruvananthapuram",
    "madurai",
    "varanasi",
    "agra",
    "dehradun",
]

STATE_SLUGS = [
    "maharashtra",
    "delhi",
    "karnataka",
    "tamil-nadu",
    "gujarat",
    "uttar-pradesh",
    "andhra-pradesh",
    "arunachal-pradesh",
    "assam",
    "bihar",
    "chhattisgarh",
    "goa",
    "haryana",
    "himachal-pradesh",
    "jharkhand",
    "kerala",
    "madhya-pradesh",
    "manipur",
    "meghalaya",
    "mizoram",
    "nagaland",
    "odisha",
    "punjab",
    "rajasthan",
    "sikkim",
    "hyderabad",
    "tripura",
    "uttarakhand",
    "west-bengal",
    "andaman-and-nicobar",
    "chandigarh",
    "daman-and-diu",
    "jammu-and-kashmir",
    "lakshadweep",
    "puducherry",
]

# All 29 currency codes from CurrencyCatalog.java -> 58 bidirectional pair slugs.
CURRENCY_CODES = [
    "USD", "EUR", "GBP", "AED", "SAR", "CAD", "AUD", "SGD", "JPY", "CHF",
    "QAR", "KWD", "OMR", "BHD", "CNY", "HKD", "MYR", "IDR", "BND", "BDT",
    "NPR", "PKR", "BTN", "LKR", "NZD", "BRL", "MXN", "RUB", "MUR",
]


def get_unique_location_slugs() -> list[str]:
    """Return ordered unique location slugs across countries, cities, and states."""
    seen: set[str] = set()
    ordered: list[str] = []
    for slug in COUNTRY_SLUGS + CITY_SLUGS + STATE_SLUGS:
        clean = slug.strip().lower()
        if clean and clean not in seen:
            seen.add(clean)
            ordered.append(clean)
    return ordered


def get_all_currency_pair_slugs() -> list[str]:
    """Return all 58 bidirectional currency pair slugs matching CurrencyCatalog.java."""
    pairs: list[str] = []
    for code in CURRENCY_CODES:
        low = code.lower()
        pairs.append(f"{low}-inr")
        pairs.append(f"inr-{low}")
    return pairs


BU_DATA_RE = re.compile(
    r"<script[^>]*\bid=[\"']bu-data[\"'][^>]*>([\s\S]*?)</script>", re.IGNORECASE
)
APP_JSON_SCRIPT_RE = re.compile(
    r"<script[^>]*type=[\"']application/(?:ld\+)?json[\"'][^>]*>([\s\S]*?)</script>",
    re.IGNORECASE,
)
TBODY_RE = re.compile(
    r"<tbody[^>]*\bid=[\"']bu-tbody[\"'][^>]*>([\s\S]*?)</tbody>", re.IGNORECASE
)
GOLD_TR_RE = re.compile(
    r"Gold\s+(\d+)\s*(?:Carat|Karat|C|K)\b[\s\S]*?</tr>", re.IGNORECASE
)
SILVER_TR_RE = re.compile(
    r"(?:Silver[^<\n]*?(?:Fine|999|Sterling|925|Coin|900|German|800)|"
    r"(?:Fine|Sterling|Coin|German)\s+Silver)[\s\S]*?</tr>",
    re.IGNORECASE,
)
TD_NUM_RE = re.compile(r"<td[^>]*>\s*([\d,]+(?:\.\d+)?)\s*</td>", re.IGNORECASE)
LIVE_SECTION_RE = re.compile(
    r"<section[^>]*\baria-labelledby=[\"']live-h[\"'][^>]*>([\s\S]*?)</section>",
    re.IGNORECASE,
)
TKT_ARTICLE_RE = re.compile(
    r"<article[^>]*class=[\"'][^\"']*\btkt\b[^\"']*[\"'][^>]*>([\s\S]*?)</article>",
    re.IGNORECASE,
)
TKT_NAME_RE = re.compile(
    r"<div[^>]*class=[\"'][^\"']*\bnm\b[^\"']*[\"'][^>]*>([\s\S]*?)</div>",
    re.IGNORECASE,
)
TKT_PRICE_RE = re.compile(
    r"<div[^>]*class=[\"'][^\"']*\bpr\b[^\"']*[\"'][^>]*>(?:\s*<small[^>]*>([^<]*)</small>)?\s*([\d,]+(?:\.\d+)?)\s*</div>",
    re.IGNORECASE,
)
TKT_CHANGE_RE = re.compile(
    r"<div[^>]*class=[\"'][^\"']*\bcl\b([^\"']*)[\"'][^>]*>([\s\S]*?)</div>",
    re.IGNORECASE,
)
TKT_CHANGE_NUMS_RE = re.compile(
    r"([+\-\u2212]?[\d,]+(?:\.\d+)?)\s*\(\s*([+\-\u2212]?[\d.]+)%\s*\)"
)
TKT_LOW_HIGH_RE = re.compile(
    r"Low\s*([\d,]+(?:\.\d+)?)[\s\S]*?High\s*([\d,]+(?:\.\d+)?)", re.IGNORECASE
)
TKT_PREV_CLOSE_RE = re.compile(
    r"Previous\s+close\s*([\d,]+(?:\.\d+)?)", re.IGNORECASE
)
NEWS_CARD_RE = re.compile(
    r"<a[^>]*class=[\"'][^\"']*\bnr\b[^\"']*[\"'][^>]*href=[\"']([^\"']+)[\"'][^>]*>([\s\S]*?)</a>",
    re.IGNORECASE,
)
NEWS_IMG_RE = re.compile(r"<img[^>]*\bsrc=[\"']([^\"']+)[\"']", re.IGNORECASE)
NEWS_TITLE_RE = re.compile(
    r"<span[^>]*class=[\"'][^\"']*\bnrt\b[^\"']*[\"'][^>]*>([\s\S]*?)(?:<small[^>]*>([\s\S]*?)</small>)?\s*</span>",
    re.IGNORECASE,
)
MONO_RATE_RE = re.compile(
    r"<div[^>]*class=[\"'][^\"']*mono[^\"']*[\"'][^>]*>\s*1\s+[A-Z]{3}\s*=[^<]+?[A-Z]{3}\s*</div>",
    re.IGNORECASE,
)
STRIP_SCRIPT_STYLE_RE = re.compile(
    r"<(script|style|noscript|iframe)\b[^>]*>[\s\S]*?</\1>", re.IGNORECASE
)


def parse_clean_double(raw: object) -> float:
    """Parse formatted numeric text safely, returning 0.0 on invalid or non-finite values."""
    if isinstance(raw, (int, float)):
        val = float(raw)
        return val if math.isfinite(val) else 0.0
    if not isinstance(raw, str) or not raw.strip():
        return 0.0
    try:
        normalized = raw.replace(",", "").replace("\u2212", "-").strip()
        val = float(normalized)
        return val if math.isfinite(val) else 0.0
    except ValueError:
        return 0.0


def strip_html(raw: str | None) -> str:
    """Strip HTML tags and decode entities into normalized single-line text."""
    if not raw:
        return ""
    no_tags = re.sub(r"<[^>]+>", " ", raw)
    collapsed = re.sub(r"\s+", " ", no_tags).strip()
    return html.unescape(collapsed)


def fetch_http_bytes(
    url: str, timeout: int = 15, retries: int = 2, headers: dict[str, str] | None = None
) -> bytes:
    """Fetch URL bytes with transparent gzip/deflate decoding and retry backoff."""
    req_headers = dict(BROWSER_HEADERS)
    if headers:
        req_headers.update(headers)
    last_err: Exception | None = None
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers=req_headers, method="GET")
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read()
                encoding = (resp.headers.get("Content-Encoding") or "").lower()
                if "gzip" in encoding:
                    return gzip.decompress(raw)
                if "deflate" in encoding:
                    return zlib.decompress(raw)
                return raw
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_err = exc
            if attempt < retries:
                time.sleep(0.8 * (attempt + 1))
    raise RuntimeError(f"Failed GET {url}: {last_err}")


def fetch_http_text(url: str, timeout: int = 15, retries: int = 2) -> str:
    return fetch_http_bytes(url, timeout=timeout, retries=retries).decode(
        "utf-8", errors="replace"
    )


def extract_bu_data_json(raw_payload: str) -> dict | None:
    """Extract primary JSON object from raw JSON or HTML <script id='bu-data'>."""
    if not raw_payload:
        return None
    stripped = raw_payload.strip()
    if stripped.startswith("{"):
        try:
            parsed = json.loads(stripped)
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError:
            pass

    m = BU_DATA_RE.search(raw_payload)
    if m:
        try:
            parsed = json.loads(m.group(1).strip())
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError:
            pass

    for block in APP_JSON_SCRIPT_RE.findall(raw_payload):
        candidate = block.strip()
        if '"gold"' not in candidate:
            continue
        try:
            parsed = json.loads(candidate)
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError:
            continue
    return None


def _normalize_gold_rows(rows: list | None) -> list[dict]:
    """Normalize gold rows to canonical descending karats ('24K', '22K', ...) with 6 prices."""
    by_karat: dict[int, list[float]] = {}
    if isinstance(rows, list):
        for row in rows:
            if not isinstance(row, dict):
                continue
            k_raw = str(row.get("k") or "").strip()
            p_raw = row.get("p")
            m = re.match(r"^(\d+)", k_raw)
            if not m or not isinstance(p_raw, list) or not p_raw:
                continue
            karat = int(m.group(1))
            vals = [round(max(0.0, parse_clean_double(v)), 2) for v in p_raw[:6]]
            while len(vals) < 6:
                vals.append(0.0)
            if vals[1] > 0 or vals[0] > 0:
                if vals[1] <= 0 and vals[0] > 0:
                    vals[1] = round(vals[0] * 10.0, 2)
                by_karat[karat] = vals

    if 24 not in by_karat and by_karat:
        ref_k = max(by_karat.keys())
        if ref_k > 0:
            by_karat[24] = [round(v * (24.0 / ref_k), 2) for v in by_karat[ref_k]]

    canonical_order = [24, 22, 20, 18, 14, 10]
    ordered_keys = [k for k in canonical_order if k in by_karat] + sorted(
        (k for k in by_karat if k not in canonical_order), reverse=True
    )
    return [{"k": f"{k}K", "p": by_karat[k]} for k in ordered_keys]


def _normalize_silver_rows(rows: list | None) -> list[dict]:
    """Normalize silver purity rows to canonical names ('Fine', 'Sterling', 'Coin', 'German')."""
    by_name: dict[str, list[float]] = {}
    if isinstance(rows, list):
        for row in rows:
            if not isinstance(row, dict):
                continue
            raw_k = str(row.get("k") or "").strip()
            lower_k = raw_k.lower()
            p_raw = row.get("p")
            if not raw_k or not isinstance(p_raw, list) or not p_raw:
                continue
            vals = [round(max(0.0, parse_clean_double(v)), 2) for v in p_raw[:6]]
            while len(vals) < 6:
                vals.append(0.0)
            if vals[0] <= 0 and vals[3] <= 0:
                continue
            if "999" in lower_k or "fine" in lower_k:
                name = "Fine"
            elif "925" in lower_k or "sterling" in lower_k:
                name = "Sterling"
            elif "900" in lower_k or "coin" in lower_k:
                name = "Coin"
            elif "800" in lower_k or "german" in lower_k:
                name = "German"
            else:
                name = raw_k
            by_name.setdefault(name, vals)

    canonical_order = ["Fine", "Sterling", "Coin", "German"]
    ordered_names = [n for n in canonical_order if n in by_name] + [
        n for n in by_name if n not in canonical_order
    ]
    return [{"k": n, "p": by_name[n]} for n in ordered_names]


def _normalize_peak(peak_obj: object) -> dict | None:
    if not isinstance(peak_obj, dict):
        return None
    low = max(0.0, parse_clean_double(peak_obj.get("low")))
    low_d = str(peak_obj.get("low_d") or "")
    ath = max(
        0.0,
        parse_clean_double(
            peak_obj.get("ath") or peak_obj.get("v") or peak_obj.get("value")
        ),
    )
    ath_d = str(
        peak_obj.get("ath_d") or peak_obj.get("d") or peak_obj.get("date") or ""
    )
    if ath <= 0 and low <= 0:
        return None
    return {"low": low, "low_d": low_d, "ath": ath, "ath_d": ath_d}


def _epoch_day_to_iso(raw_date: object) -> str:
    if isinstance(raw_date, (int, float)) and not isinstance(raw_date, bool):
        days = int(raw_date)
        if 5000 < days < 50000:
            return datetime.fromtimestamp(days * 86400, tz=timezone.utc).strftime(
                "%Y-%m-%d"
            )
        return str(days)
    return str(raw_date or "").strip()


def _sample_points(points: list[list], max_count: int) -> list[list]:
    if len(points) <= max_count:
        return points
    step = max(1, len(points) // max_count)
    sampled = [points[i] for i in range(0, len(points), step)]
    if sampled and sampled[-1] != points[-1]:
        sampled.append(points[-1])
    return sampled


def _normalize_series_metal(raw_series: object) -> dict[str, list[list]]:
    """Convert raw epoch-day list or bucketed dict into {'2w', '1y', '10y'} ISO series."""
    if isinstance(raw_series, dict):
        out: dict[str, list[list]] = {}
        for bucket in ("2w", "1y", "10y"):
            arr = raw_series.get(bucket)
            if not isinstance(arr, list):
                continue
            cleaned: list[list] = []
            for pair in arr:
                if not isinstance(pair, (list, tuple)) or len(pair) < 2:
                    continue
                val = parse_clean_double(pair[1])
                if val > 0:
                    cleaned.append([_epoch_day_to_iso(pair[0]), round(val, 2)])
            if cleaned:
                out[bucket] = cleaned
        return out

    if isinstance(raw_series, list):
        points: list[list] = []
        for pair in raw_series:
            if not isinstance(pair, (list, tuple)) or len(pair) < 2:
                continue
            val = parse_clean_double(pair[1])
            if val > 0:
                points.append([_epoch_day_to_iso(pair[0]), round(val, 2)])
        if not points:
            return {}
        return {
            "2w": points[-14:],
            "1y": points[-365:],
            "10y": _sample_points(points, 120),
        }
    return {}


def parse_exchange_tickers(raw_html: str) -> dict[str, dict]:
    """Extract live MCX & COMEX tickers matching BullionsDataParser rules."""
    m_sec = LIVE_SECTION_RE.search(raw_html)
    area = m_sec.group(1) if m_sec else raw_html
    tickers: dict[str, dict] = {}
    for card_html in TKT_ARTICLE_RE.findall(area):
        nm_m = TKT_NAME_RE.search(card_html)
        title = strip_html(nm_m.group(1)) if nm_m else ""
        lower_title = title.lower()

        pr_m = TKT_PRICE_RE.search(card_html)
        if not pr_m:
            continue
        cur_sym = html.unescape((pr_m.group(1) or "").strip())
        price = parse_clean_double(pr_m.group(2))
        if price <= 0:
            continue

        change_amt = 0.0
        change_pct = 0.0
        cl_m = TKT_CHANGE_RE.search(card_html)
        if cl_m:
            cl_classes = (cl_m.group(1) or "").lower()
            cl_text = strip_html(cl_m.group(2))
            nums_m = TKT_CHANGE_NUMS_RE.search(cl_text)
            if nums_m:
                change_amt = parse_clean_double(nums_m.group(1))
                change_pct = parse_clean_double(nums_m.group(2))
                if "dn" in cl_classes or "\u25bc" in cl_text:
                    change_amt = -abs(change_amt)
                    change_pct = -abs(change_pct)

        low = 0.0
        high = 0.0
        hl_m = TKT_LOW_HIGH_RE.search(card_html)
        if hl_m:
            low = parse_clean_double(hl_m.group(1))
            high = parse_clean_double(hl_m.group(2))

        prev_close = 0.0
        pv_m = TKT_PREV_CLOSE_RE.search(card_html)
        if pv_m:
            prev_close = parse_clean_double(pv_m.group(1))

        entry = {
            "title": title,
            "cur": cur_sym,
            "price": round(price, 2),
            "change_amt": round(change_amt, 2),
            "change_pct": round(change_pct, 2),
            "low": round(low, 2),
            "high": round(high, 2),
            "prev_close": round(prev_close, 2),
        }
        is_gold = "gold" in lower_title
        is_silver = "silver" in lower_title
        is_india = "india" in lower_title or "mcx" in lower_title
        is_us = "us " in lower_title or "comex" in lower_title or cur_sym == "$"
        if is_gold and is_india:
            tickers["mcx_gold"] = entry
        elif is_silver and is_india:
            tickers["mcx_silver"] = entry
        elif is_gold and is_us:
            tickers["comex_gold"] = entry
        elif is_silver and is_us:
            tickers["comex_silver"] = entry
    return tickers


def parse_news_headlines(raw_html: str, base_url: str) -> list[dict]:
    """Extract up to 10 news cards resolving relative URLs cleanly."""
    items: list[dict] = []
    for href, inner in NEWS_CARD_RE.findall(raw_html):
        if len(items) >= 10:
            break
        raw_url = html.unescape(href).strip()
        if not raw_url:
            continue
        abs_url = urllib.parse.urljoin(base_url.rstrip("/") + "/", raw_url)
        img_m = NEWS_IMG_RE.search(inner)
        raw_img = html.unescape(img_m.group(1)).strip() if img_m else ""
        abs_img = (
            urllib.parse.urljoin(base_url.rstrip("/") + "/", raw_img) if raw_img else ""
        )
        t_m = NEWS_TITLE_RE.search(inner)
        if not t_m:
            continue
        title = strip_html(t_m.group(1))
        date_str = strip_html(t_m.group(2)) if t_m.group(2) else ""
        if title:
            items.append(
                {
                    "title": title,
                    "date": date_str,
                    "url": abs_url,
                    "image_url": abs_img,
                }
            )
    return items


def _parse_html_table_fallback(raw_html: str) -> tuple[list[dict], list[dict]]:
    """Extract Gold and Silver price tables directly from HTML if JSON is absent."""
    tb_m = TBODY_RE.search(raw_html)
    area = tb_m.group(1) if tb_m else raw_html

    raw_gold: list[dict] = []
    for m in GOLD_TR_RE.finditer(area):
        karat = int(m.group(1))
        nums = [parse_clean_double(x) for x in TD_NUM_RE.findall(m.group(0))[:6]]
        if nums and nums[0] > 0:
            raw_gold.append({"k": f"{karat}K", "p": nums})

    raw_silver: list[dict] = []
    for m in SILVER_TR_RE.finditer(raw_html):
        block = m.group(0)
        low_block = block.lower()
        nums = [parse_clean_double(x) for x in TD_NUM_RE.findall(block)[:6]]
        if not nums or (nums[0] <= 0 and (len(nums) < 4 or nums[3] <= 0)):
            continue
        if "999" in low_block or "fine" in low_block:
            key = "Fine"
        elif "925" in low_block or "sterling" in low_block:
            key = "Sterling"
        elif "900" in low_block or "coin" in low_block:
            key = "Coin"
        else:
            key = "German"
        raw_silver.append({"k": key, "p": nums})

    return _normalize_gold_rows(raw_gold), _normalize_silver_rows(raw_silver)


def _compute_pct_fallback(pct: float, series_buckets: dict[str, list[list]]) -> float:
    if abs(pct) >= 1e-4:
        return round(pct, 2)
    s2w = series_buckets.get("2w") or []
    if len(s2w) >= 2 and s2w[-2][1] > 0:
        return round(((s2w[-1][1] - s2w[-2][1]) / s2w[-2][1]) * 100.0, 2)
    return 0.0


def parse_bullions_html(
    raw_html: str,
    default_slug: str,
    base_url: str,
    include_tickers_and_news: bool = True,
) -> dict | None:
    """Parse bullions HTML into the exact canonical JSON schema expected by BullionsDataParser."""
    bu_json = extract_bu_data_json(raw_html)
    gold_rows: list[dict] = []
    silver_rows: list[dict] = []
    gold_pct = 0.0
    silver_pct = 0.0
    gold_peak = None
    silver_peak = None
    gold_series: dict[str, list[list]] = {}
    silver_series: dict[str, list[list]] = {}
    html_fallback = False

    if bu_json:
        place = str(bu_json.get("place") or "").strip()
        slug = str(bu_json.get("slug") or default_slug).strip()
        stamp = str(bu_json.get("stamp") or "").strip()
        cur_raw = bu_json.get("cur") if isinstance(bu_json.get("cur"), dict) else {}
        cur = {
            "s": str(cur_raw.get("s") or "₹"),
            "w": str(cur_raw.get("w") or ""),
        }
        root_peak = (
            bu_json.get("peak") if isinstance(bu_json.get("peak"), dict) else {}
        )

        gold_obj = (
            bu_json.get("gold") if isinstance(bu_json.get("gold"), dict) else {}
        )
        gold_pct = parse_clean_double(gold_obj.get("pct"))
        gold_peak = _normalize_peak(root_peak.get("gold") or gold_obj.get("peak"))
        gold_rows = _normalize_gold_rows(gold_obj.get("rows"))

        silver_obj = (
            bu_json.get("silver") if isinstance(bu_json.get("silver"), dict) else {}
        )
        silver_pct = parse_clean_double(silver_obj.get("pct"))
        silver_peak = _normalize_peak(root_peak.get("silver") or silver_obj.get("peak"))
        silver_rows = _normalize_silver_rows(silver_obj.get("rows"))

        series_obj = (
            bu_json.get("series") if isinstance(bu_json.get("series"), dict) else {}
        )
        gold_series = _normalize_series_metal(series_obj.get("gold"))
        silver_series = _normalize_series_metal(series_obj.get("silver"))
    else:
        place = default_slug.replace("-", " ").title()
        slug = default_slug
        stamp = datetime.now(timezone.utc).strftime("%d %b %Y, %H:%M UTC")
        cur = {"s": "₹", "w": "rupees"}

    if not gold_rows:
        tbl_gold, tbl_silver = _parse_html_table_fallback(raw_html)
        if tbl_gold:
            gold_rows = tbl_gold
            html_fallback = True
        if not silver_rows and tbl_silver:
            silver_rows = tbl_silver

    if not gold_rows:
        return None

    if not silver_rows:
        _, tbl_silver = _parse_html_table_fallback(raw_html)
        if tbl_silver:
            silver_rows = tbl_silver

    gold_pct = _compute_pct_fallback(gold_pct, gold_series)
    silver_pct = _compute_pct_fallback(silver_pct, silver_series)

    snapshot: dict = {
        "place": place,
        "slug": slug,
        "stamp": stamp,
        "estimated_backup": False,
        "html_fallback": html_fallback,
        "cur": cur,
        "gold": {
            "pct": gold_pct,
            "rows": gold_rows,
        },
    }
    if gold_peak:
        snapshot["gold"]["peak"] = gold_peak

    if silver_rows:
        snapshot["silver"] = {
            "pct": silver_pct,
            "rows": silver_rows,
        }
        if silver_peak:
            snapshot["silver"]["peak"] = silver_peak

    series_out: dict = {}
    if gold_series:
        series_out["gold"] = gold_series
    if silver_series:
        series_out["silver"] = silver_series
    if series_out:
        snapshot["series"] = series_out

    if include_tickers_and_news:
        tickers = parse_exchange_tickers(raw_html)
        if tickers:
            snapshot["tickers"] = tickers
        headlines = parse_news_headlines(raw_html, base_url)
        if headlines:
            snapshot["headlines"] = headlines

    return snapshot


def sanitize_currency_html(raw_html: str) -> str | None:
    """Validate and strip scripts/styles from a currency page for lightweight mirror storage."""
    if not raw_html or not MONO_RATE_RE.search(raw_html):
        return None
    cleaned = STRIP_SCRIPT_STYLE_RE.sub("", raw_html)
    cleaned = re.sub(r"<!--[\s\S]*?-->", "", cleaned)
    return cleaned.strip()


def parse_frankfurter_v2_json(raw: str) -> dict[str, float]:
    """Parse Frankfurter v2 array JSON into latest INR price per 1 unit map."""
    arr = json.loads(raw)
    if not isinstance(arr, list):
        return {}
    inr_per_unit: dict[str, float] = {}
    latest_dates: dict[str, str] = {}
    for item in arr:
        if not isinstance(item, dict):
            continue
        quote = str(item.get("quote") or "").strip().upper()
        date_str = str(item.get("date") or "").strip()
        rate = parse_clean_double(item.get("rate"))
        if not quote or rate <= 0:
            continue
        prev_date = latest_dates.get(quote)
        if prev_date is None or date_str >= prev_date:
            latest_dates[quote] = date_str
            inr_per_unit[quote] = 1.0 / rate

    usd = inr_per_unit.get("USD", 0.0)
    if usd > 0:
        inr_per_unit.setdefault("AED", usd / AED_USD_PEG)
        inr_per_unit.setdefault("SAR", usd / SAR_USD_PEG)
        inr_per_unit.setdefault("QAR", usd / QAR_USD_PEG)
        inr_per_unit.setdefault("OMR", usd / OMR_USD_PEG)
        inr_per_unit.setdefault("BHD", usd / BHD_USD_PEG)
    sgd = inr_per_unit.get("SGD", 0.0)
    if sgd > 0:
        inr_per_unit.setdefault("BND", sgd)
    inr_per_unit.setdefault("NPR", 1.0 / NPR_INR_PEG)
    inr_per_unit.setdefault("BTN", 1.0)
    return inr_per_unit


def fetch_frankfurter_v2_rates(frankfurter_url: str) -> dict[str, float] | None:
    """Fetch full base=INR rates (XAU, XAG, and 200 currencies) in 1 call."""
    base = frankfurter_url.rstrip("/")
    url = f"{base}?base=INR"
    try:
        raw = fetch_http_text(url, timeout=12, retries=2)
        inr_map = parse_frankfurter_v2_json(raw)
        return inr_map if inr_map else None
    except Exception:
        return None


def fetch_frankfurter_v2_history_anchors(
    frankfurter_url: str, inr_per_unit: dict[str, float]
) -> dict[str, list[tuple[str, float, float]]]:
    """Fetch 7-day + 1-year filtered Frankfurter v2 quotes to populate real % changes & history tables."""
    if not inr_per_unit:
        return {}
    base = frankfurter_url.rstrip("/")
    quotes_list = ",".join(CURRENCY_CODES)
    now_dt = datetime.now(timezone.utc)
    from_1y = datetime.fromtimestamp(now_dt.timestamp() - 372 * 86400, tz=timezone.utc).strftime("%Y-%m-%d")
    url = f"{base}?base=INR&from={from_1y}&quotes={quotes_list}"
    try:
        raw = fetch_http_text(url, timeout=15, retries=1)
        arr = json.loads(raw)
        if not isinstance(arr, list):
            return {}
    except Exception:
        return {}

    by_quote: dict[str, list[tuple[str, float]]] = {}
    for item in arr:
        if not isinstance(item, dict):
            continue
        q = str(item.get("quote", "")).strip().upper()
        d = str(item.get("date", "")).strip()
        val = parse_clean_double(item.get("rate"))
        if q and d and val > 0:
            by_quote.setdefault(q, []).append((d, 1.0 / val))

    anchors_out: dict[str, list[tuple[str, float, float]]] = {}
    targets = (
        ("Yesterday", 1),
        ("1 week ago", 7),
        ("1 month ago", 30),
        ("6 months ago", 180),
        ("1 year ago", 365),
    )
    for code, series in by_quote.items():
        series.sort(key=lambda x: x[0])
        current_rate = inr_per_unit.get(code, series[-1][1])
        if current_rate <= 0:
            continue
        rows: list[tuple[str, float, float]] = []
        for label, days_ago in targets:
            target_date = datetime.fromtimestamp(
                now_dt.timestamp() - days_ago * 86400, tz=timezone.utc
            ).strftime("%Y-%m-%d")
            best_rate = series[0][1]
            for d, r in series:
                if d <= target_date:
                    best_rate = r
                else:
                    break
            if label == "Yesterday" and len(series) >= 2:
                best_rate = series[-2][1]
            pct = ((current_rate - best_rate) / best_rate) * 100.0 if best_rate > 0 else 0.0
            rows.append((label, best_rate, pct))
        anchors_out[code] = rows
    return anchors_out


def parse_yahoo_chart_json(raw: str, title: str, cur: str) -> dict | None:
    """Parse Yahoo Finance v8 chart JSON into an ExchangeTicker dict."""
    try:
        data = json.loads(raw)
        res = data["chart"]["result"][0]
        meta = res.get("meta") or {}
        price = parse_clean_double(meta.get("regularMarketPrice"))
        if price <= 0:
            return None

        closes_raw = (
            ((res.get("indicators") or {}).get("quote") or [{}])[0].get("close") or []
        )
        valid_closes = [parse_clean_double(c) for c in closes_raw if c is not None]
        valid_closes = [c for c in valid_closes if c > 0]
        if len(valid_closes) >= 2:
            prev_close = valid_closes[-2]
        else:
            prev_close = parse_clean_double(
                meta.get("previousClose") or meta.get("chartPreviousClose")
            )

        change_amt = (price - prev_close) if prev_close > 0 else 0.0
        change_pct = ((change_amt / prev_close) * 100.0) if prev_close > 0 else 0.0
        low = parse_clean_double(meta.get("regularMarketDayLow"))
        high = parse_clean_double(meta.get("regularMarketDayHigh"))
        return {
            "title": title,
            "cur": cur,
            "price": round(price, 2),
            "change_amt": round(change_amt, 2),
            "change_pct": round(change_pct, 2),
            "low": round(low, 2),
            "high": round(high, 2),
            "prev_close": round(prev_close, 2),
        }
    except Exception:
        return None


def fetch_yahoo_finance_tickers(
    yahoo_chart_base: str = DEFAULT_YAHOO_CHART_BASE,
) -> tuple[dict[str, dict], float]:
    """Fetch live COMEX Gold (GC=F), COMEX Silver (SI=F), and USD/INR (INR=X)."""
    tickers: dict[str, dict] = {}
    usd_inr = 0.0
    base = yahoo_chart_base.rstrip("/")
    targets = (
        ("GC=F", "comex_gold", "US Gold Futures (COMEX)", "$"),
        ("SI=F", "comex_silver", "US Silver Futures (COMEX)", "$"),
        ("INR=X", "usd_inr", "USD/INR", "₹"),
    )
    for symbol, key, title, cur in targets:
        url = f"{base}/{urllib.parse.quote(symbol)}?interval=1d&range=5d"
        try:
            raw = fetch_http_text(url, timeout=8, retries=1)
            entry = parse_yahoo_chart_json(raw, title=title, cur=cur)
            if entry:
                if key == "usd_inr":
                    usd_inr = entry["price"]
                else:
                    tickers[key] = entry
        except Exception:
            continue
    return tickers, usd_inr


def _extract_span_number(html_doc: str, span_ids: tuple[str, ...]) -> float:
    for sid in span_ids:
        m = re.search(
            rf'id=["\']{re.escape(sid)}["\'][^>]*>\s*([^<]+?)\s*<',
            html_doc,
            re.IGNORECASE,
        )
        if m:
            val = parse_clean_double(m.group(1))
            if val > 0:
                return val
    return 0.0


def parse_ibja_html(raw_html: str) -> dict[str, float] | None:
    """Extract IBJA official India benchmark rates (per 10g gold / per 1kg silver)."""
    if not raw_html:
        return None
    g999_pm = _extract_span_number(raw_html, ("lblGold999_PM",))
    g999_am = _extract_span_number(raw_html, ("lblGold999_AM",))
    g999 = g999_pm if g999_pm > 0 else g999_am
    if g999 <= 0:
        per_1g = _extract_span_number(raw_html, ("GoldRatesCompare999",))
        if per_1g > 0:
            g999 = per_1g * 10.0

    if not (50000.0 <= g999 <= 500000.0):
        return None

    g916 = _extract_span_number(raw_html, ("lblGold916_PM", "lblGold916_AM"))
    if g916 <= 0:
        per_1g_916 = _extract_span_number(raw_html, ("GoldRatesCompare916",))
        g916 = (per_1g_916 * 10.0) if per_1g_916 > 0 else round(g999 * (22.0 / 24.0), 2)

    g750 = _extract_span_number(raw_html, ("lblGold750_PM", "lblGold750_AM"))
    g585 = _extract_span_number(raw_html, ("lblGold585_PM", "lblGold585_AM"))
    silver = _extract_span_number(raw_html, ("lblSilver999_PM", "lblSilver999_AM"))

    gold_pct = 0.0
    if g999_pm > 0 and g999_am > 0:
        gold_pct = round(((g999_pm - g999_am) / g999_am) * 100.0, 2)

    return {
        "g999_10g": g999,
        "g916_10g": g916,
        "g750_10g": g750 if g750 > 0 else round(g999 * 0.75, 2),
        "g585_10g": g585 if g585 > 0 else round(g999 * (14.0 / 24.0), 2),
        "silver_kg": silver,
        "gold_pct": gold_pct,
    }


def fetch_ibja_india_rates(ibja_url: str = DEFAULT_IBJA_URL) -> dict[str, float] | None:
    try:
        raw_html = fetch_http_text(ibja_url, timeout=12, retries=1)
        return parse_ibja_html(raw_html)
    except Exception:
        return None


def _build_unit_ladder(per_1g: float) -> list[float]:
    return [
        round(per_1g),
        round(per_1g * 10.0),
        round(per_1g * 100.0),
        round(per_1g * 1000.0),
        round(per_1g * GRAMS_PER_TROY_OZ),
        round(per_1g * GRAMS_PER_TOLA),
    ]


def _assemble_india_backup_snapshot(
    *,
    gold24k_1g: float,
    fine_silver_1g: float,
    gold_pct: float,
    stamp_label: str,
    estimated_backup: bool,
    inr_per_unit: dict[str, float] | None,
    yahoo_tickers: dict[str, dict] | None,
    prev_snapshot: dict | None,
) -> dict:
    gold_rows = [
        {"k": f"{k}K", "p": _build_unit_ladder(gold24k_1g * (k / 24.0))}
        for k in (24, 22, 20, 18, 14, 10)
    ]
    snap: dict = {
        "place": "India",
        "slug": "india",
        "stamp": stamp_label,
        "estimated_backup": estimated_backup,
        "html_fallback": False,
        "cur": {"s": "₹", "w": "rupees"},
        "gold": {"pct": round(gold_pct, 2), "rows": gold_rows},
    }

    if fine_silver_1g > 0:
        silver_rows = [
            {"k": name, "p": _build_unit_ladder(fine_silver_1g * ratio)}
            for name, ratio in (
                ("Fine", 1.0),
                ("Sterling", 0.925),
                ("Coin", 0.9),
                ("German", 0.8),
            )
        ]
        snap["silver"] = {"pct": 0.0, "rows": silver_rows}

    tickers: dict[str, dict] = dict(yahoo_tickers) if yahoo_tickers else {}
    if inr_per_unit:
        xau_oz = inr_per_unit.get("XAU", 0.0)
        xag_oz = inr_per_unit.get("XAG", 0.0)
        usd_inr = inr_per_unit.get("USD", 0.0)
        if usd_inr > 1.0 and xau_oz > 10000.0 and "comex_gold" not in tickers:
            comex_g = round(xau_oz / usd_inr, 2)
            tickers["comex_gold"] = {
                "title": "US Gold Spot",
                "cur": "$",
                "price": comex_g,
                "change_amt": 0.0,
                "change_pct": 0.0,
                "low": 0.0,
                "high": 0.0,
                "prev_close": comex_g,
            }
        if usd_inr > 1.0 and xag_oz > 100.0 and "comex_silver" not in tickers:
            comex_s = round(xag_oz / usd_inr, 2)
            tickers["comex_silver"] = {
                "title": "US Silver Spot",
                "cur": "$",
                "price": comex_s,
                "change_amt": 0.0,
                "change_pct": 0.0,
                "low": 0.0,
                "high": 0.0,
                "prev_close": comex_s,
            }

    if prev_snapshot and isinstance(prev_snapshot.get("tickers"), dict):
        for tk_key, tk_val in prev_snapshot["tickers"].items():
            if tk_key not in tickers and isinstance(tk_val, dict):
                tickers[tk_key] = tk_val
    if tickers:
        snap["tickers"] = tickers

    if prev_snapshot:
        for key in ("series", "headlines"):
            if key in prev_snapshot:
                snap[key] = prev_snapshot[key]
        if "peak" in prev_snapshot.get("gold", {}):
            snap["gold"]["peak"] = prev_snapshot["gold"]["peak"]
        if "silver" in snap and "peak" in prev_snapshot.get("silver", {}):
            snap["silver"]["peak"] = prev_snapshot["silver"]["peak"]
    return snap


def build_ibja_backup_snapshot(
    ibja_rates: dict[str, float],
    ibja_gold_mult: float,
    ibja_silver_mult: float,
    inr_per_unit: dict[str, float] | None = None,
    yahoo_tickers: dict[str, dict] | None = None,
    prev_snapshot: dict | None = None,
) -> dict | None:
    """Build India retail snapshot from official IBJA rates + retail GST calibration."""
    g999_10g = ibja_rates.get("g999_10g", 0.0)
    if g999_10g <= 30000.0:
        return None
    safe_g_mult = ibja_gold_mult if 0.98 <= ibja_gold_mult <= 1.10 else DEFAULT_IBJA_GOLD_MULTIPLIER
    safe_s_mult = ibja_silver_mult if 0.98 <= ibja_silver_mult <= 1.15 else DEFAULT_IBJA_SILVER_MULTIPLIER

    gold24k_1g = (g999_10g / 10.0) * safe_g_mult
    sil_kg = ibja_rates.get("silver_kg", 0.0)
    fine_1g = ((sil_kg / 1000.0) * safe_s_mult) if sil_kg > 10000.0 else 0.0
    if fine_1g <= 0 and inr_per_unit and inr_per_unit.get("XAG", 0.0) > 100.0:
        fine_1g = (inr_per_unit["XAG"] / GRAMS_PER_TROY_OZ) * DEFAULT_SILVER_MULTIPLIER

    return _assemble_india_backup_snapshot(
        gold24k_1g=gold24k_1g,
        fine_silver_1g=fine_1g,
        gold_pct=ibja_rates.get("gold_pct", 0.0),
        stamp_label=datetime.now(timezone.utc).strftime("%d %b %Y, %H:%M UTC (IBJA)"),
        estimated_backup=False,
        inr_per_unit=inr_per_unit,
        yahoo_tickers=yahoo_tickers,
        prev_snapshot=prev_snapshot,
    )


def build_frankfurter_backup_snapshot(
    inr_per_unit: dict[str, float],
    gold_mult: float,
    silver_mult: float,
    prev_snapshot: dict | None = None,
    yahoo_tickers: dict[str, dict] | None = None,
) -> dict | None:
    """Construct calibrated India fallback snapshot when bullions.co.in and IBJA are unreachable."""
    xau_oz = inr_per_unit.get("XAU", 0.0)
    usd_inr = inr_per_unit.get("USD", 0.0)
    if xau_oz <= 10000.0 and yahoo_tickers and "comex_gold" in yahoo_tickers and usd_inr > 1.0:
        xau_oz = yahoo_tickers["comex_gold"]["price"] * usd_inr
    if xau_oz <= 10000.0:
        return None

    safe_gold_mult = gold_mult if 1.02 <= gold_mult <= 1.45 else DEFAULT_GOLD_MULTIPLIER
    safe_silver_mult = (
        silver_mult if 1.02 <= silver_mult <= 1.50 else DEFAULT_SILVER_MULTIPLIER
    )

    gold24k_1g = (xau_oz / GRAMS_PER_TROY_OZ) * safe_gold_mult
    xag_oz = inr_per_unit.get("XAG", 0.0)
    if xag_oz <= 100.0 and yahoo_tickers and "comex_silver" in yahoo_tickers and usd_inr > 1.0:
        xag_oz = yahoo_tickers["comex_silver"]["price"] * usd_inr
    fine_1g = ((xag_oz / GRAMS_PER_TROY_OZ) * safe_silver_mult) if xag_oz > 100.0 else 0.0

    return _assemble_india_backup_snapshot(
        gold24k_1g=gold24k_1g,
        fine_silver_1g=fine_1g,
        gold_pct=(yahoo_tickers or {}).get("comex_gold", {}).get("change_pct", 0.0),
        stamp_label=datetime.now(timezone.utc).strftime("%d %b %Y, %H:%M UTC Est."),
        estimated_backup=True,
        inr_per_unit=inr_per_unit,
        yahoo_tickers=yahoo_tickers,
        prev_snapshot=prev_snapshot,
    )


def _extract_snap_core_numbers(snap: dict) -> tuple[float, float, float, float, float, float]:
    """Return (g24_10g, g22_10g, g18_10g, g14_10g, sil_kg, g24_oz) from snapshot."""
    g24 = g22 = g18 = g14 = g24_oz = 0.0
    for row in snap.get("gold", {}).get("rows", []):
        k = str(row.get("k") or "").upper()
        p = row.get("p") or []
        p10 = parse_clean_double(p[1]) if len(p) > 1 else 0.0
        if p10 <= 0 and len(p) > 0:
            p10 = parse_clean_double(p[0]) * 10.0
        if k.startswith("24"):
            g24 = p10
            g24_oz = parse_clean_double(p[4]) if len(p) > 4 else 0.0
        elif k.startswith("22"):
            g22 = p10
        elif k.startswith("18"):
            g18 = p10
        elif k.startswith("14"):
            g14 = p10

    if g24 > 0:
        if g22 <= 0:
            g22 = round(g24 * (22.0 / 24.0), 2)
        if g18 <= 0:
            g18 = round(g24 * (18.0 / 24.0), 2)
        if g14 <= 0:
            g14 = round(g24 * (14.0 / 24.0), 2)
        if g24_oz <= 0:
            g24_oz = round((g24 / 10.0) * GRAMS_PER_TROY_OZ, 2)

    sil_kg = 0.0
    for row in snap.get("silver", {}).get("rows", []):
        k = str(row.get("k") or "").lower()
        p = row.get("p") or []
        if "fine" in k or "999" in k or not sil_kg:
            sil_kg = parse_clean_double(p[3]) if len(p) > 3 else 0.0
            if sil_kg <= 0 and len(p) > 0:
                sil_kg = parse_clean_double(p[0]) * 1000.0
            if "fine" in k or "999" in k:
                break
    return g24, g22, g18, g14, sil_kg, g24_oz


def validate_rates_snapshot(snap: dict | None) -> tuple[bool, str]:
    """Sanity-check India primary snapshot before publishing to CDN."""
    if not isinstance(snap, dict):
        return False, "Snapshot is empty or not a JSON object."
    g24, g22, _, _, sil_kg, _ = _extract_snap_core_numbers(snap)
    if not (50000.0 <= g24 <= 500000.0) or not math.isfinite(g24):
        return False, f"Invalid 24K gold 10g price: {g24}"
    if not (40000.0 <= g22 < g24) or not math.isfinite(g22):
        return False, f"Invalid 22K gold 10g price ({g22}) relative to 24K ({g24})"
    if "silver" in snap and sil_kg > 0:
        if not (30000.0 <= sil_kg <= 1000000.0) or not math.isfinite(sil_kg):
            return False, f"Invalid Fine silver 1kg price: {sil_kg}"
    return True, "OK"


def validate_locations_bundle(bundle: dict | None, min_locations: int = 50) -> tuple[bool, str]:
    """Verify locations bundle has valid coverage and clean finite numbers."""
    if not isinstance(bundle, dict) or not isinstance(bundle.get("locations"), dict):
        return False, "Locations bundle missing locations map."
    locs = bundle["locations"]
    if len(locs) < min_locations:
        return False, f"Too few locations ({len(locs)} < {min_locations})."
    valid_count = 0
    for slug, snap in locs.items():
        if not isinstance(snap, dict):
            continue
        g24, _, _, _, _, _ = _extract_snap_core_numbers(snap)
        if g24 > 0 and math.isfinite(g24):
            valid_count += 1
    if valid_count < min_locations:
        return False, f"Too few valid location prices ({valid_count} < {min_locations})."
    return True, "OK"


def _compute_calibration(
    live_snap: dict,
    inr_per_unit: dict[str, float] | None,
    ibja_rates: dict[str, float] | None,
    prev_snapshot: dict | None,
) -> dict[str, float]:
    prev_cal = (prev_snapshot or {}).get("calibration") or {}
    gold_mult = float(prev_cal.get("gold_mult") or DEFAULT_GOLD_MULTIPLIER)
    silver_mult = float(prev_cal.get("silver_mult") or DEFAULT_SILVER_MULTIPLIER)
    ibja_gold_mult = float(prev_cal.get("ibja_gold_mult") or DEFAULT_IBJA_GOLD_MULTIPLIER)
    ibja_silver_mult = float(prev_cal.get("ibja_silver_mult") or DEFAULT_IBJA_SILVER_MULTIPLIER)

    g24_10g, _, _, _, sil_kg, _ = _extract_snap_core_numbers(live_snap)

    if inr_per_unit:
        xau_oz = inr_per_unit.get("XAU", 0.0)
        if xau_oz > 10000.0 and g24_10g > 30000.0:
            spot_10g = (xau_oz / GRAMS_PER_TROY_OZ) * 10.0
            ratio = g24_10g / spot_10g
            if 1.02 <= ratio <= 1.45:
                gold_mult = ratio

        xag_oz = inr_per_unit.get("XAG", 0.0)
        if xag_oz > 100.0 and sil_kg > 30000.0:
            spot_kg = (xag_oz / GRAMS_PER_TROY_OZ) * 1000.0
            ratio = sil_kg / spot_kg
            if 1.02 <= ratio <= 1.50:
                silver_mult = ratio

    if ibja_rates:
        ib_g = ibja_rates.get("g999_10g", 0.0)
        if ib_g > 30000.0 and g24_10g > 30000.0:
            ratio = g24_10g / ib_g
            if 0.98 <= ratio <= 1.10:
                ibja_gold_mult = ratio
        ib_s = ibja_rates.get("silver_kg", 0.0)
        if ib_s > 10000.0 and sil_kg > 30000.0:
            ratio = sil_kg / ib_s
            if 0.98 <= ratio <= 1.15:
                ibja_silver_mult = ratio

    return {
        "gold_mult": round(gold_mult, 4),
        "silver_mult": round(silver_mult, 4),
        "ibja_gold_mult": round(ibja_gold_mult, 4),
        "ibja_silver_mult": round(ibja_silver_mult, 4),
    }


def _compute_location_spreads(
    locations_map: dict[str, dict],
    india_g24: float,
    india_sil: float,
    inr_per_unit: dict[str, float] | None,
    prev_spreads: dict[str, dict] | None,
) -> dict[str, dict]:
    """Learn per-slug ratio vs national India rate (or local spot for global hubs)."""
    spreads: dict[str, dict] = dict(prev_spreads) if isinstance(prev_spreads, dict) else {}
    xau_inr_oz = (inr_per_unit or {}).get("XAU", 0.0)

    for slug, snap in locations_map.items():
        if not isinstance(snap, dict) or snap.get("estimated_backup"):
            continue
        g24, _, _, _, sil_kg, _ = _extract_snap_core_numbers(snap)
        if g24 <= 0:
            continue

        if slug in COUNTRY_META:
            _, cur_code, _, _, _, is_dubai_scaled, _ = COUNTRY_META[slug]
            fx_inr = 1.0 if cur_code == "INR" else (inr_per_unit or {}).get(cur_code, 0.0)
            if xau_inr_oz > 10000.0 and fx_inr > 0:
                raw_local_10g = ((xau_inr_oz / fx_inr) / GRAMS_PER_TROY_OZ) * 10.0
                effective_g24 = (g24 * 10.0) if (is_dubai_scaled and g24 < 1000.0) else g24
                ratio = effective_g24 / raw_local_10g if raw_local_10g > 0 else 1.0
                if 0.85 <= ratio <= 1.45:
                    spreads[slug] = {"type": "country", "g24_spot_mult": round(ratio, 4)}
        elif india_g24 > 30000.0:
            g_ratio = g24 / india_g24
            s_ratio = (sil_kg / india_sil) if (india_sil > 10000.0 and sil_kg > 10000.0) else 1.0
            if 0.90 <= g_ratio <= 1.12:
                spreads[slug] = {
                    "type": "india",
                    "g_ratio": round(g_ratio, 5),
                    "s_ratio": round(s_ratio if 0.85 <= s_ratio <= 1.15 else 1.0, 5),
                }
    return spreads


def synthesize_location_snapshot(
    slug: str,
    india_snap: dict,
    inr_per_unit: dict[str, float] | None,
    spreads: dict[str, dict] | None,
    prev_snap: dict | None,
) -> dict | None:
    """Generate fresh moving location snapshot from national benchmark or spot when scraping fails."""
    india_g24, _, _, _, india_sil, _ = _extract_snap_core_numbers(india_snap)
    india_pct = parse_clean_double((india_snap.get("gold") or {}).get("pct"))
    spread_info = (spreads or {}).get(slug) or {}
    stamp_now = _now_ist_stamp()

    if slug in COUNTRY_META:
        place, cur_code, cur_sym, cur_word, has_silver, is_dubai_scaled, default_mult = COUNTRY_META[slug]
        xau_inr_oz = (inr_per_unit or {}).get("XAU", 0.0)
        xag_inr_oz = (inr_per_unit or {}).get("XAG", 0.0)
        fx_inr = 1.0 if cur_code == "INR" else (inr_per_unit or {}).get(cur_code, 0.0)
        if xau_inr_oz > 10000.0 and fx_inr > 0:
            mult = float(spread_info.get("g24_spot_mult") or default_mult)
            local_24k_1g = ((xau_inr_oz / fx_inr) / GRAMS_PER_TROY_OZ) * mult
            scale = 0.1 if is_dubai_scaled else 1.0
            gold_rows = [
                {"k": f"{k}K", "p": [round(v * scale, 2 if is_dubai_scaled else 0) for v in _build_unit_ladder(local_24k_1g * (k / 24.0))]}
                for k in (24, 22, 20, 18, 14, 10)
            ]
            out: dict = {
                "place": place,
                "slug": slug,
                "stamp": stamp_now + " Est.",
                "estimated_backup": True,
                "cur": {"s": cur_sym, "w": cur_word},
                "gold": {"pct": india_pct, "rows": gold_rows},
            }
            if has_silver and xag_inr_oz > 100.0:
                sil_1g = ((xag_inr_oz / fx_inr) / GRAMS_PER_TROY_OZ) * mult
                out["silver"] = {
                    "pct": 0.0,
                    "rows": [{"k": n, "p": _build_unit_ladder(sil_1g * r)} for n, r in (("Fine", 1.0), ("Sterling", 0.925), ("Coin", 0.9), ("German", 0.8))],
                }
            if prev_snap and "series" in prev_snap:
                out["series"] = prev_snap["series"]
            return out
    elif india_g24 > 30000.0:
        g_ratio = float(spread_info.get("g_ratio") or 1.0)
        s_ratio = float(spread_info.get("s_ratio") or 1.0)
        city_g24_1g = (india_g24 * g_ratio) / 10.0
        city_sil_1g = ((india_sil * s_ratio) / 1000.0) if india_sil > 10000.0 else 0.0
        place = str((prev_snap or {}).get("place") or slug.replace("-", " ").title())
        out = {
            "place": place,
            "slug": slug,
            "stamp": stamp_now + " Est.",
            "estimated_backup": True,
            "cur": {"s": "₹", "w": "rupees"},
            "gold": {
                "pct": india_pct,
                "rows": [{"k": f"{k}K", "p": _build_unit_ladder(city_g24_1g * (k / 24.0))} for k in (24, 22, 20, 18, 14, 10)],
            },
        }
        if city_sil_1g > 0:
            out["silver"] = {
                "pct": parse_clean_double((india_snap.get("silver") or {}).get("pct")),
                "rows": [{"k": n, "p": _build_unit_ladder(city_sil_1g * r)} for n, r in (("Fine", 1.0), ("Sterling", 0.925), ("Coin", 0.9), ("German", 0.8))],
            }
        if prev_snap and "series" in prev_snap:
            out["series"] = prev_snap["series"]
        return out

    if isinstance(prev_snap, dict):
        carried = dict(prev_snap)
        carried["stale_carried_over"] = True
        return carried
    return None


def build_locations_summary_bundle(
    locations_bundle: dict, source_label: str, now_iso: str
) -> dict:
    """Produce lightweight ~12KB locations_summary.json for fast list tabs."""
    summary_locs: dict[str, dict] = {}
    for slug, snap in (locations_bundle.get("locations") or {}).items():
        if not isinstance(snap, dict):
            continue
        g24, g22, g18, g14, sil_kg, g24_oz = _extract_snap_core_numbers(snap)
        if g24 <= 0:
            continue
        cur_obj = snap.get("cur") if isinstance(snap.get("cur"), dict) else {}
        summary_locs[slug] = {
            "place": str(snap.get("place") or slug.replace("-", " ").title()),
            "slug": slug,
            "stamp": str(snap.get("stamp") or ""),
            "cur": str(cur_obj.get("s") or "₹"),
            "g24": round(g24, 2),
            "g22": round(g22, 2),
            "g18": round(g18, 2),
            "g14": round(g14, 2),
            "sil": round(sil_kg, 2),
            "oz": round(g24_oz, 2),
            "pct": round(parse_clean_double((snap.get("gold") or {}).get("pct")), 2),
            "hasSilver": bool(sil_kg > 0 and "silver" in snap),
            "estimated": bool(snap.get("estimated_backup") or snap.get("stale_carried_over")),
        }
    return {
        "generated_at_utc": now_iso,
        "generated_at_ist": _utc_iso_to_ist_string(now_iso),
        "source": source_label,
        "total_slugs": len(summary_locs),
        "locations": summary_locs,
    }


def _format_fx_value(val: float, target_code: str) -> str:
    sym = CURRENCY_SYMBOLS.get(target_code.upper(), "")
    if val >= 1.0:
        return f"{sym}{val:,.2f}".strip()
    return f"{sym}{val:.4f}".strip()


def build_synthetic_currency_html(
    pair_slug: str,
    rate: float,
    stamp_str: str,
    history_rows: list[tuple[str, float, float]] | None = None,
) -> str | None:
    """Build lightweight HTML matching CurrencyPageParser & ForexRateFetcher regexes."""
    if rate <= 0 or "-" not in pair_slug:
        return None
    parts = pair_slug.lower().split("-", 1)
    if len(parts) != 2:
        return None
    from_code, to_code = parts[0].upper(), parts[1].upper()
    formatted = _format_fx_value(rate, to_code)
    ladder_html = "".join(
        f"<div><small>{m} {from_code}</small><b>{_format_fx_value(rate * m, to_code)}</b></div>"
        for m in (1, 10, 100, 1000, 10000)
    )
    daily_pct = 0.0
    daily_amt = 0.0
    table_rows_html = ""
    if history_rows:
        for label, hist_rate, pct in history_rows:
            if label == "Yesterday":
                daily_pct = pct
                daily_amt = rate - hist_rate
            else:
                if abs(pct) < 0.005:
                    cls = "neutral"
                    sign = ""
                elif pct > 0:
                    cls = "up"
                    sign = "+"
                else:
                    cls = "dn"
                    sign = ""
                table_rows_html += (
                    f"<tr><td>{label}</td>"
                    f"<td>{_format_fx_value(hist_rate, to_code)}</td>"
                    f'<td class="{cls}">{sign}{pct:.2f}%</td></tr>'
                )
    if abs(daily_pct) < 0.005:
        cls_day = "neutral"
        arrow = "— "
        sign_pct = ""
    elif daily_pct > 0:
        cls_day = "up"
        arrow = "▲ +"
        sign_pct = "+"
    else:
        cls_day = "dn"
        arrow = "▼ "
        sign_pct = ""
    history_table = f'<table class="bu-tab"><tbody>{table_rows_html}</tbody></table>' if table_rows_html else ""
    return (
        "<!doctype html><html><body>"
        f"<h1>{from_code} to {to_code} Exchange Rate</h1>"
        f"<p>Updated {stamp_str}</p>"
        f'<div class="mono">1 {from_code} = {formatted} {to_code}</div>'
        f'<p class="{cls_day}">{arrow}{daily_amt:.4f} ({sign_pct}{daily_pct:.2f}%) since yesterday</p>'
        f'<div class="bu-fx">{ladder_html}</div>'
        f"{history_table}"
        "</body></html>"
    )


def build_all_synthetic_currency_pages(
    inr_per_unit: dict[str, float],
    history_anchors: dict[str, list[tuple[str, float, float]]] | None = None,
) -> dict[str, str]:
    """Generate all 58 bidirectional currency HTML pages directly from Frankfurter v2."""
    if not inr_per_unit:
        return {}
    stamp_str = _now_ist_stamp()
    pages: dict[str, str] = {}
    for code in CURRENCY_CODES:
        inr_val = inr_per_unit.get(code.upper(), 0.0)
        if inr_val <= 0:
            continue
        low = code.lower()
        code_rows = (history_anchors or {}).get(code.upper())
        inv_now = 1.0 / inr_val
        inv_rows: list[tuple[str, float, float]] | None = None
        if code_rows:
            inv_rows = []
            for lbl, hr, _pct in code_rows:
                inv_hr = (1.0 / hr) if hr > 0 else 0.0
                inv_pct = ((inv_now - inv_hr) / inv_hr) * 100.0 if inv_hr > 0 else 0.0
                inv_rows.append((lbl, inv_hr, inv_pct))
        to_inr = build_synthetic_currency_html(f"{low}-inr", inr_val, stamp_str, code_rows)
        from_inr = build_synthetic_currency_html(f"inr-{low}", 1.0 / inr_val, stamp_str, inv_rows)
        if to_inr:
            pages[f"{low}-inr"] = to_inr
        if from_inr:
            pages[f"inr-{low}"] = from_inr
    return pages


def build_health_report(
    *,
    status: str,
    primary_source: str,
    now_iso: str,
    duration_sec: float,
    live_rates: dict | None,
    locations_bundle: dict | None,
    currency_count: int,
    errors: list[str],
) -> dict:
    g24 = g22 = sil_kg = 0.0
    if isinstance(live_rates, dict):
        g24, g22, _, _, sil_kg, _ = _extract_snap_core_numbers(live_rates)
    ist_now = datetime.fromtimestamp(time.time() + 19800, tz=timezone.utc).strftime(
        "%Y-%m-%d %H:%M:%S IST"
    )
    return {
        "status": status,
        "primary_source": primary_source,
        "updated_at_utc": now_iso,
        "updated_at_ist": ist_now,
        "duration_sec": round(duration_sec, 2),
        "india_24k_10g": g24,
        "india_22k_10g": g22,
        "india_silver_1kg": sil_kg,
        "locations_total": (locations_bundle or {}).get("total_slugs", 0),
        "locations_fresh": (locations_bundle or {}).get("fresh_count", 0),
        "locations_synthesized": (locations_bundle or {}).get("synthesized_count", 0),
        "locations_carried_over": (locations_bundle or {}).get("carried_over_count", 0),
        "currency_pairs_count": currency_count,
        "errors": errors,
    }


def send_alert_webhook(webhook_url: str, title: str, details: str) -> None:
    """Send optional Slack/Discord/generic JSON alert without failing the main job."""
    if not webhook_url or not webhook_url.startswith(("https://", "http://")):
        return
    payload = json.dumps({"content": f"**{title}**\n{details}", "text": f"{title}: {details}"}).encode("utf-8")
    req = urllib.request.Request(
        webhook_url,
        data=payload,
        headers={"Content-Type": "application/json", "User-Agent": "BullionSpacesUpdater/2.0"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=8):
            pass
    except Exception:
        pass


def _hmac_sha256(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def _sign_spaces_v4(
    method: str,
    host: str,
    canonical_uri: str,
    region: str,
    access_key: str,
    secret_key: str,
    extra_headers: dict[str, str],
    payload_sha256: str,
) -> dict[str, str]:
    now = datetime.now(timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")

    headers_lower = {k.lower(): v.strip() for k, v in extra_headers.items()}
    headers_lower["host"] = host
    headers_lower["x-amz-content-sha256"] = payload_sha256
    headers_lower["x-amz-date"] = amz_date

    sorted_keys = sorted(headers_lower.keys())
    canonical_headers = "".join(f"{k}:{headers_lower[k]}\n" for k in sorted_keys)
    signed_headers = ";".join(sorted_keys)

    canonical_request = "\n".join(
        [
            method,
            canonical_uri,
            "",
            canonical_headers,
            signed_headers,
            payload_sha256,
        ]
    )
    credential_scope = f"{date_stamp}/{region}/s3/aws4_request"
    string_to_sign = "\n".join(
        [
            "AWS4-HMAC-SHA256",
            amz_date,
            credential_scope,
            hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
        ]
    )

    k_date = _hmac_sha256(f"AWS4{secret_key}".encode("utf-8"), date_stamp)
    k_region = _hmac_sha256(k_date, region)
    k_service = _hmac_sha256(k_region, "s3")
    k_signing = _hmac_sha256(k_service, "aws4_request")
    signature = hmac.new(
        k_signing, string_to_sign.encode("utf-8"), hashlib.sha256
    ).hexdigest()

    headers_out = dict(extra_headers)
    headers_out["Host"] = host
    headers_out["x-amz-content-sha256"] = payload_sha256
    headers_out["x-amz-date"] = amz_date
    headers_out["Authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{credential_scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )
    return headers_out


def build_object_key(prefix: str, relative_path: str) -> str:
    clean_prefix = prefix.strip("/")
    clean_rel = relative_path.lstrip("/")
    return f"{clean_prefix}/{clean_rel}" if clean_prefix else clean_rel


def spaces_put_bytes(
    *,
    bucket: str,
    region: str,
    object_key: str,
    body: bytes,
    access_key: str,
    secret_key: str,
    content_type: str = "application/json; charset=utf-8",
    cache_control: str = CACHE_CONTROL_FEED,
    acl: str = "public-read",
    retries: int = 2,
) -> str:
    """Upload bytes to DigitalOcean Spaces using AWS SigV4 PutObject."""
    host = f"{bucket}.{region}.digitaloceanspaces.com"
    canonical_uri = "/" + urllib.parse.quote(object_key.lstrip("/"), safe="/-_.~")
    url = f"https://{host}{canonical_uri}"
    payload_sha256 = hashlib.sha256(body).hexdigest()

    base_headers = {
        "Cache-Control": cache_control,
        "Content-Type": content_type,
        "x-amz-acl": acl,
    }
    last_err: Exception | None = None
    for attempt in range(retries + 1):
        signed_headers = _sign_spaces_v4(
            method="PUT",
            host=host,
            canonical_uri=canonical_uri,
            region=region,
            access_key=access_key,
            secret_key=secret_key,
            extra_headers=base_headers,
            payload_sha256=payload_sha256,
        )
        req = urllib.request.Request(
            url, data=body, headers=signed_headers, method="PUT"
        )
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                if resp.status not in (200, 201, 204):
                    raise RuntimeError(f"Unexpected Spaces status {resp.status}")
                return f"https://{bucket}.{region}.cdn.digitaloceanspaces.com{canonical_uri}"
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace")
            last_err = RuntimeError(f"HTTP {exc.code} PUT {url}: {err_body}")
            if exc.code < 500:
                break
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_err = exc
        if attempt < retries:
            time.sleep(1.0 * (attempt + 1))
    raise RuntimeError(f"Spaces upload failed for {object_key}: {last_err}")


def spaces_get_bytes(
    *,
    bucket: str,
    region: str,
    object_key: str,
    access_key: str,
    secret_key: str,
) -> bytes | None:
    """Download object bytes directly from Spaces origin (bypassing CDN edge cache)."""
    host = f"{bucket}.{region}.digitaloceanspaces.com"
    canonical_uri = "/" + urllib.parse.quote(object_key.lstrip("/"), safe="/-_.~")
    url = f"https://{host}{canonical_uri}"
    empty_sha256 = hashlib.sha256(b"").hexdigest()
    signed_headers = _sign_spaces_v4(
        method="GET",
        host=host,
        canonical_uri=canonical_uri,
        region=region,
        access_key=access_key,
        secret_key=secret_key,
        extra_headers={},
        payload_sha256=empty_sha256,
    )
    req = urllib.request.Request(url, headers=signed_headers, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            return resp.read()
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return None
        raise
    except Exception:
        return None


def _fetch_previous_public_json(cdn_url: str) -> dict | None:
    try:
        sep = "&" if "?" in cdn_url else "?"
        busted_url = f"{cdn_url}{sep}_cb={int(time.time())}"
        raw = fetch_http_text(busted_url, timeout=10, retries=0)
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, dict) else None
    except Exception:
        return None


def _fetch_previous_json_prefer_origin(
    *,
    bucket: str,
    region: str,
    object_key: str,
    cdn_base: str,
    access_key: str = "",
    secret_key: str = "",
) -> dict | None:
    """Read prior JSON directly from Spaces origin when credentials exist, else bust CDN."""
    if access_key and secret_key:
        try:
            raw_bytes = spaces_get_bytes(
                bucket=bucket,
                region=region,
                object_key=object_key,
                access_key=access_key,
                secret_key=secret_key,
            )
            if raw_bytes:
                parsed = json.loads(raw_bytes.decode("utf-8"))
                if isinstance(parsed, dict):
                    return parsed
        except Exception:
            pass
    return _fetch_previous_public_json(f"{cdn_base.rstrip('/')}/{object_key}")


def purge_do_cdn_cache(
    *,
    api_token: str,
    endpoint_id: str,
    files: list[str],
) -> bool:
    """Optional DigitalOcean CDN purge for instant global POP eviction when configured."""
    token = (api_token or "").strip()
    ep_id = (endpoint_id or "").strip()
    if not token or not ep_id or not files:
        return False
    clean_files = [f.lstrip("/") for f in files if f and f.strip()]
    if not clean_files:
        return False
    url = f"https://api.digitalocean.com/v2/cdn/endpoints/{urllib.parse.quote(ep_id)}/cache"
    payload = json.dumps({"files": clean_files[:50]}).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=payload,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "User-Agent": "BullionSpacesUpdater/2.0",
        },
        method="DELETE",
    )
    try:
        with urllib.request.urlopen(req, timeout=12) as resp:
            return resp.status in (200, 202, 204)
    except Exception as exc:
        print(f"[WARN] DigitalOcean CDN purge skipped/failed: {exc}", file=sys.stderr)
        return False


def _fetch_single_location(
    slug: str, base_url: str, delay_sec: float = 0.0
) -> tuple[str, dict | None]:
    if delay_sec > 0:
        time.sleep(delay_sec)
    url = f"{base_url.rstrip('/')}/location/{slug}/"
    try:
        raw_html = fetch_http_text(url, timeout=14, retries=1)
        parsed = parse_bullions_html(
            raw_html,
            default_slug=slug,
            base_url=base_url,
            include_tickers_and_news=False,
        )
        return slug, parsed
    except Exception:
        return slug, None


def _fetch_single_currency(
    pair_slug: str, base_url: str, delay_sec: float = 0.0
) -> tuple[str, str | None]:
    if delay_sec > 0:
        time.sleep(delay_sec)
    url = f"{base_url.rstrip('/')}/currency/{pair_slug}/"
    try:
        raw_html = fetch_http_text(url, timeout=14, retries=1)
        return pair_slug, sanitize_currency_html(raw_html)
    except Exception:
        return pair_slug, None


def collect_all_market_data(
    *,
    base_url: str,
    frankfurter_url: str,
    ibja_url: str = DEFAULT_IBJA_URL,
    yahoo_chart_base: str = DEFAULT_YAHOO_CHART_BASE,
    prev_rates: dict | None = None,
    prev_locations: dict | None = None,
    include_locations: bool = True,
    currencies_mode: str = "frankfurter",
    max_workers: int = 8,
) -> tuple[dict, dict | None, dict | None, dict[str, str], dict]:
    """Collect India primary rates, 75+ locations, summary, and currency mirror with 4-source failover."""
    started_at = time.monotonic()
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    errors: list[str] = []

    inr_per_unit = fetch_frankfurter_v2_rates(frankfurter_url)
    yahoo_tickers, yahoo_usd = fetch_yahoo_finance_tickers(yahoo_chart_base)
    if yahoo_usd > 1.0:
        if inr_per_unit is None:
            inr_per_unit = {}
        inr_per_unit.setdefault("USD", yahoo_usd)

    ibja_rates = fetch_ibja_india_rates(ibja_url)

    live_rates: dict | None = None
    primary_source = "bullions.co.in"
    bullions_alive = False
    try:
        home_html = fetch_http_text(base_url.rstrip("/") + "/", timeout=18, retries=2)
        candidate = parse_bullions_html(
            home_html,
            default_slug="india",
            base_url=base_url,
            include_tickers_and_news=True,
        )
        ok, reason = validate_rates_snapshot(candidate)
        if ok and candidate is not None:
            live_rates = candidate
            bullions_alive = True
        else:
            errors.append(f"bullions.co.in validation failed: {reason}")
    except Exception as exc:
        errors.append(f"bullions.co.in primary failed: {exc}")
        print(f"[WARN] Primary India fetch failed: {exc}", file=sys.stderr)

    if live_rates is not None:
        live_rates["calibration"] = _compute_calibration(
            live_rates, inr_per_unit, ibja_rates, prev_rates
        )
        # Supplement missing COMEX tickers from Yahoo Finance if absent on bullions HTML
        if yahoo_tickers:
            tickers_obj = live_rates.setdefault("tickers", {})
            for tk_key, tk_val in yahoo_tickers.items():
                tickers_obj.setdefault(tk_key, tk_val)
    else:
        prev_cal = (prev_rates or {}).get("calibration") or {}
        if ibja_rates:
            candidate = build_ibja_backup_snapshot(
                ibja_rates,
                float(prev_cal.get("ibja_gold_mult") or DEFAULT_IBJA_GOLD_MULTIPLIER),
                float(prev_cal.get("ibja_silver_mult") or DEFAULT_IBJA_SILVER_MULTIPLIER),
                inr_per_unit=inr_per_unit,
                yahoo_tickers=yahoo_tickers,
                prev_snapshot=prev_rates,
            )
            ok, _ = validate_rates_snapshot(candidate)
            if ok and candidate is not None:
                live_rates = candidate
                primary_source = "ibjarates.com"

        if live_rates is None and inr_per_unit:
            candidate = build_frankfurter_backup_snapshot(
                inr_per_unit,
                float(prev_cal.get("gold_mult") or DEFAULT_GOLD_MULTIPLIER),
                float(prev_cal.get("silver_mult") or DEFAULT_SILVER_MULTIPLIER),
                prev_snapshot=prev_rates,
                yahoo_tickers=yahoo_tickers,
            )
            ok, _ = validate_rates_snapshot(candidate)
            if ok and candidate is not None:
                live_rates = candidate
                primary_source = "frankfurter_v2"

        if live_rates is None and prev_rates:
            ok, _ = validate_rates_snapshot(prev_rates)
            if ok:
                live_rates = dict(prev_rates)
                live_rates["stale_carried_over"] = True
                primary_source = "stale_cache"

        if live_rates is None:
            raise RuntimeError(
                "All upstream sources (bullions.co.in, ibjarates.com, Frankfurter v2, Yahoo) failed with no prior cache."
            )

    live_rates["generated_at_utc"] = now_iso
    live_rates["generated_at_ist"] = _utc_iso_to_ist_string(now_iso)
    live_rates["source"] = primary_source

    locations_bundle: dict | None = None
    locations_summary: dict | None = None
    if include_locations:
        prev_map = (prev_locations or {}).get("locations")
        if not isinstance(prev_map, dict):
            prev_map = {}
        prev_spreads = (prev_locations or {}).get("spreads")
        if not isinstance(prev_spreads, dict):
            prev_spreads = {}

        slugs = get_unique_location_slugs()
        locations_map: dict[str, dict] = {}
        ok_count = 0
        synthesized_count = 0
        carried_count = 0

        if bullions_alive:
            with ThreadPoolExecutor(max_workers=max(1, max_workers)) as pool:
                futures = {
                    pool.submit(
                        _fetch_single_location, slug, base_url, (idx % max_workers) * 0.08
                    ): slug
                    for idx, slug in enumerate(slugs)
                }
                for fut in as_completed(futures):
                    slug, snap = fut.result()
                    if snap is not None:
                        locations_map[slug] = snap
                        ok_count += 1

            # Re-check India homepage after location scraping if >=8s elapsed so
            # live_rates.json captures the latest 5-min upstream tick alongside cities.
            if (time.monotonic() - started_at) >= 8.0:
                try:
                    refreshed_html = fetch_http_text(
                        base_url.rstrip("/") + "/", timeout=12, retries=0
                    )
                    refreshed = parse_bullions_html(
                        refreshed_html,
                        default_slug="india",
                        base_url=base_url,
                        include_tickers_and_news=True,
                    )
                    ref_ok, _ = validate_rates_snapshot(refreshed)
                    if ref_ok and refreshed is not None:
                        ref_g24, _, _, _, _, _ = _extract_snap_core_numbers(refreshed)
                        cur_g24, _, _, _, _, _ = _extract_snap_core_numbers(live_rates)
                        if (refreshed.get("stamp") != live_rates.get("stamp")) or (
                            abs(ref_g24 - cur_g24) >= 0.01
                        ):
                            refreshed["calibration"] = _compute_calibration(
                                refreshed, inr_per_unit, ibja_rates, prev_rates
                            )
                            if yahoo_tickers:
                                t_obj = refreshed.setdefault("tickers", {})
                                for tk_key, tk_val in yahoo_tickers.items():
                                    t_obj.setdefault(tk_key, tk_val)
                            now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                            refreshed["generated_at_utc"] = now_iso
                            refreshed["generated_at_ist"] = _utc_iso_to_ist_string(now_iso)
                            refreshed["source"] = primary_source
                            live_rates = refreshed
                except Exception:
                    pass

        india_g24, _, _, _, india_sil, _ = _extract_snap_core_numbers(live_rates)
        spreads = _compute_location_spreads(
            locations_map, india_g24, india_sil, inr_per_unit, prev_spreads
        )

        for slug in slugs:
            if slug in locations_map:
                continue
            synth = synthesize_location_snapshot(
                slug=slug,
                india_snap=live_rates,
                inr_per_unit=inr_per_unit,
                spreads=spreads,
                prev_snap=prev_map.get(slug),
            )
            if synth is not None:
                locations_map[slug] = synth
                if synth.get("stale_carried_over"):
                    carried_count += 1
                else:
                    synthesized_count += 1

        ordered_locations = {s: locations_map[s] for s in slugs if s in locations_map}
        locations_bundle = {
            "generated_at_utc": now_iso,
            "source": primary_source,
            "total_slugs": len(ordered_locations),
            "fresh_count": ok_count,
            "synthesized_count": synthesized_count,
            "carried_over_count": carried_count,
            "spreads": spreads,
            "locations": ordered_locations,
        }
        locations_summary = build_locations_summary_bundle(
            locations_bundle, primary_source, now_iso
        )

    currency_pages: dict[str, str] = {}
    if currencies_mode == "frankfurter":
        history_anchors = fetch_frankfurter_v2_history_anchors(frankfurter_url, inr_per_unit or {})
        currency_pages = build_all_synthetic_currency_pages(inr_per_unit or {}, history_anchors)
    elif currencies_mode == "bullions":
        pairs = get_all_currency_pair_slugs()
        with ThreadPoolExecutor(max_workers=max(1, max_workers)) as pool:
            futures = {
                pool.submit(
                    _fetch_single_currency, pair, base_url, (idx % max_workers) * 0.08
                ): pair
                for idx, pair in enumerate(pairs)
            }
            for fut in as_completed(futures):
                pair, cleaned_html = fut.result()
                if cleaned_html:
                    currency_pages[pair] = cleaned_html
        if not currency_pages and inr_per_unit:
            currency_pages = build_all_synthetic_currency_pages(inr_per_unit)

    status = "ok" if (bullions_alive and not errors) else "fallback"
    health = build_health_report(
        status=status,
        primary_source=primary_source,
        now_iso=now_iso,
        duration_sec=time.monotonic() - started_at,
        live_rates=live_rates,
        locations_bundle=locations_bundle,
        currency_count=len(currency_pages),
        errors=errors,
    )
    return live_rates, locations_bundle, locations_summary, currency_pages, health


def _encode_compact_json(payload: dict) -> bytes:
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode(
        "utf-8"
    )


def verify_public_cdn_mirror(
    cdn_base: str, prefix: str, check_currencies: bool = True
) -> tuple[bool, str]:
    """Verify trailing-slash mirror paths and summary JSON resolve HTTP 200 on DO Spaces CDN."""
    checks = [
        (build_object_key(prefix, "live_rates.json"), "gold"),
        (build_object_key(prefix, "locations_summary.json"), "delhi"),
        (build_object_key(prefix, "bullions/"), "gold"),
        (build_object_key(prefix, "bullions/location/delhi/"), "gold"),
        (build_object_key(prefix, "health.json"), "status"),
    ]
    if check_currencies:
        checks.append((build_object_key(prefix, "bullions/currency/usd-inr/"), "mono"))

    for key, marker in checks:
        url = f"{cdn_base.rstrip('/')}/{key}"
        try:
            body = fetch_http_text(url, timeout=10, retries=1)
            if marker not in body:
                return False, f"Unexpected payload at {url}"
        except Exception as exc:
            return False, f"Mirror probe failed at {url}: {exc}"
    return True, f"All CDN mirror & API checks returned HTTP 200 under {cdn_base}/{prefix}/"


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Update JSON feeds and full Spaces mirror in DigitalOcean Spaces."
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Write generated files locally without uploading to DigitalOcean Spaces.",
    )
    parser.add_argument(
        "--out-dir",
        default="./out",
        help="Output folder used with --dry-run (default: ./out).",
    )
    parser.add_argument(
        "--rates-only",
        action="store_true",
        help="Fetch and publish only live_rates.json (skip locations and currency mirror).",
    )
    parser.add_argument(
        "--skip-currencies",
        action="store_true",
        help="Skip mirroring currency pair pages.",
    )
    parser.add_argument(
        "--currencies-mode",
        choices=("frankfurter", "bullions", "none"),
        default="frankfurter",
        help="How to build 58 FX mirror pages (default: frankfurter — zero bullions.co.in scraping).",
    )
    parser.add_argument(
        "--max-workers",
        type=int,
        default=8,
        help="Concurrent workers for fetches and Spaces uploads (default: 8).",
    )
    parser.add_argument(
        "--force-upload-all",
        action="store_true",
        help="Upload all per-location and per-currency objects even if their SHA-256 hash matches publish_state.json.",
    )
    args = parser.parse_args()

    region = (os.getenv("SPACES_REGION") or DEFAULT_SPACES_REGION).strip()
    bucket = (os.getenv("SPACES_BUCKET") or DEFAULT_SPACES_BUCKET).strip()
    prefix = (os.getenv("SPACES_PREFIX") or DEFAULT_SPACES_PREFIX).strip()
    base_url = (os.getenv("BULLIONS_BASE_URL") or DEFAULT_BULLIONS_BASE_URL).strip()
    frankfurter_url = (
        os.getenv("FRANKFURTER_V2_URL") or DEFAULT_FRANKFURTER_V2_URL
    ).strip()
    ibja_url = (os.getenv("IBJA_URL") or DEFAULT_IBJA_URL).strip()
    yahoo_chart_base = (os.getenv("YAHOO_CHART_BASE") or DEFAULT_YAHOO_CHART_BASE).strip()
    webhook_url = (os.getenv("ALERT_WEBHOOK_URL") or "").strip()

    access_key = (os.getenv("SPACES_KEY") or "").strip()
    secret_key = (os.getenv("SPACES_SECRET") or "").strip()

    if not args.dry_run and (not access_key or not secret_key):
        print(
            "ERROR: SPACES_KEY and SPACES_SECRET environment variables are required unless --dry-run is used.",
            file=sys.stderr,
        )
        return 2

    currencies_mode = "none" if (args.rates_only or args.skip_currencies) else args.currencies_mode
    cdn_base = f"https://{bucket}.{region}.cdn.digitaloceanspaces.com"
    rates_key = build_object_key(prefix, "live_rates.json")
    locations_key = build_object_key(prefix, "live_locations.json")
    summary_key = build_object_key(prefix, "locations_summary.json")
    health_key = build_object_key(prefix, "health.json")

    prev_rates = _fetch_previous_json_prefer_origin(
        bucket=bucket,
        region=region,
        object_key=rates_key,
        cdn_base=cdn_base,
        access_key=access_key,
        secret_key=secret_key,
    )
    prev_locations = (
        None
        if args.rates_only
        else _fetch_previous_json_prefer_origin(
            bucket=bucket,
            region=region,
            object_key=locations_key,
            cdn_base=cdn_base,
            access_key=access_key,
            secret_key=secret_key,
        )
    )

    try:
        live_rates, locations_bundle, locations_summary, currency_pages, health = collect_all_market_data(
            base_url=base_url,
            frankfurter_url=frankfurter_url,
            ibja_url=ibja_url,
            yahoo_chart_base=yahoo_chart_base,
            prev_rates=prev_rates,
            prev_locations=prev_locations,
            include_locations=not args.rates_only,
            currencies_mode=currencies_mode,
            max_workers=args.max_workers,
        )
    except Exception as exc:
        err_health = build_health_report(
            status="error",
            primary_source="none",
            now_iso=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            duration_sec=0.0,
            live_rates=None,
            locations_bundle=None,
            currency_count=0,
            errors=[str(exc)],
        )
        send_alert_webhook(webhook_url, "Bullion Sync Failed (Existing CDN Untouched)", str(exc))
        if not args.dry_run and access_key and secret_key:
            try:
                spaces_put_bytes(
                    bucket=bucket,
                    region=region,
                    object_key=health_key,
                    body=_encode_compact_json(err_health),
                    access_key=access_key,
                    secret_key=secret_key,
                    cache_control=CACHE_CONTROL_HEALTH,
                )
            except Exception:
                pass
        print(f"[ERROR] Sync aborted without overwriting live CDN: {exc}", file=sys.stderr)
        return 1

    # Atomic Bad-Data Guard before touching live CDN
    rates_ok, rates_reason = validate_rates_snapshot(live_rates)
    if not rates_ok:
        health["status"] = "error"
        health["errors"].append(f"Atomic guard blocked rates upload: {rates_reason}")
        send_alert_webhook(webhook_url, "Bullion Atomic Guard Triggered", rates_reason)
        print(f"[ERROR] {rates_reason}", file=sys.stderr)
        return 1

    if not args.rates_only and locations_bundle is not None:
        locs_ok, locs_reason = validate_locations_bundle(locations_bundle)
        if not locs_ok:
            health["status"] = "error"
            health["errors"].append(f"Atomic guard blocked locations upload: {locs_reason}")
            send_alert_webhook(webhook_url, "Bullion Locations Guard Triggered", locs_reason)
            print(f"[ERROR] {locs_reason}", file=sys.stderr)
            return 1

    rates_bytes = _encode_compact_json(live_rates)
    locations_bytes = (
        _encode_compact_json(locations_bundle) if locations_bundle is not None else None
    )
    summary_bytes = (
        _encode_compact_json(locations_summary) if locations_summary is not None else None
    )
    health_bytes = _encode_compact_json(health)

    if args.dry_run:
        out_dir = Path(args.out_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "live_rates.json").write_bytes(rates_bytes)
        (out_dir / "health.json").write_bytes(health_bytes)
        print(f"[DRY-RUN] Wrote live_rates.json ({len(rates_bytes):,} bytes, source={health['primary_source']})")

        mirror_root = out_dir / "mirror"
        mirror_root.mkdir(parents=True, exist_ok=True)
        (mirror_root / "home.json").write_bytes(rates_bytes)

        if locations_bytes is not None and locations_bundle is not None:
            (out_dir / "live_locations.json").write_bytes(locations_bytes)
            if summary_bytes is not None:
                (out_dir / "locations_summary.json").write_bytes(summary_bytes)
            loc_dir = mirror_root / "location"
            loc_dir.mkdir(parents=True, exist_ok=True)
            for slug, snap in locations_bundle["locations"].items():
                (loc_dir / f"{slug}.json").write_bytes(_encode_compact_json(snap))
            print(
                f"[DRY-RUN] Wrote locations_summary.json ({len(summary_bytes or b''):,} bytes) & "
                f"live_locations.json ({len(locations_bytes):,} bytes, "
                f"fresh={locations_bundle['fresh_count']}, synth={locations_bundle['synthesized_count']}, "
                f"carried={locations_bundle['carried_over_count']})"
            )

        if currency_pages:
            fx_dir = mirror_root / "currency"
            fx_dir.mkdir(parents=True, exist_ok=True)
            for pair, html_doc in currency_pages.items():
                (fx_dir / f"{pair}.html").write_text(html_doc, encoding="utf-8")
            print(f"[DRY-RUN] Wrote {len(currency_pages)} currency mirror pages (mode={currencies_mode})")
        print(f"[DRY-RUN] health.json: {health_bytes.decode('utf-8')}")
        return 0

    if health["status"] == "fallback":
        send_alert_webhook(
            webhook_url,
            f"Bullion Sync Running on Backup ({health['primary_source']})",
            "; ".join(health["errors"]),
        )

    upload_jobs: list[tuple[str, bytes, str, str]] = [
        (rates_key, rates_bytes, "application/json; charset=utf-8", CACHE_CONTROL_FEED),
        (
            build_object_key(prefix, "bullions/"),
            rates_bytes,
            "application/json; charset=utf-8",
            CACHE_CONTROL_FEED,
        ),
        (health_key, health_bytes, "application/json; charset=utf-8", CACHE_CONTROL_HEALTH),
    ]
    if locations_bytes is not None and locations_bundle is not None:
        upload_jobs.append(
            (locations_key, locations_bytes, "application/json; charset=utf-8", CACHE_CONTROL_FEED)
        )
        if summary_bytes is not None:
            upload_jobs.append(
                (summary_key, summary_bytes, "application/json; charset=utf-8", CACHE_CONTROL_FEED)
            )
        for slug, snap in locations_bundle["locations"].items():
            upload_jobs.append(
                (
                    build_object_key(prefix, f"bullions/location/{slug}/"),
                    _encode_compact_json(snap),
                    "application/json; charset=utf-8",
                    CACHE_CONTROL_FEED,
                )
            )
    for pair, html_doc in currency_pages.items():
        upload_jobs.append(
            (
                build_object_key(prefix, f"bullions/currency/{pair}/"),
                html_doc.encode("utf-8"),
                "text/html; charset=utf-8",
                CACHE_CONTROL_FEED,
            )
        )

    state_key = build_object_key(prefix, "publish_state.json")
    prev_state: dict[str, str] = {}
    if not args.force_upload_all:
        raw_state = _fetch_previous_json_prefer_origin(
            bucket=bucket,
            region=region,
            object_key=state_key,
            cdn_base=cdn_base,
            access_key=access_key,
            secret_key=secret_key,
        )
        if isinstance(raw_state, dict) and isinstance(raw_state.get("hashes"), dict):
            prev_state = {str(k): str(v) for k, v in raw_state["hashes"].items()}

    core_always_upload = {
        rates_key,
        build_object_key(prefix, "bullions/"),
        health_key,
        locations_key,
        summary_key,
    }
    new_hashes: dict[str, str] = {}
    filtered_jobs: list[tuple[str, bytes, str, str]] = []
    skipped_unchanged = 0
    for key, body, ctype, cc in upload_jobs:
        digest = hashlib.sha256(body).hexdigest()
        new_hashes[key] = digest
        if not args.force_upload_all and key not in core_always_upload and prev_state.get(key) == digest:
            skipped_unchanged += 1
            continue
        filtered_jobs.append((key, body, ctype, cc))

    state_payload = json.dumps(
        {"updated_at": health["updated_at_utc"], "hashes": new_hashes},
        separators=(",", ":"),
    ).encode("utf-8")
    filtered_jobs.append((state_key, state_payload, "application/json; charset=utf-8", CACHE_CONTROL_HEALTH))

    uploaded = 0
    with ThreadPoolExecutor(max_workers=max(1, args.max_workers)) as pool:
        futures = [
            pool.submit(
                spaces_put_bytes,
                bucket=bucket,
                region=region,
                object_key=key,
                body=body,
                access_key=access_key,
                secret_key=secret_key,
                content_type=ctype,
                cache_control=cc,
            )
            for key, body, ctype, cc in filtered_jobs
        ]
        for fut in as_completed(futures):
            fut.result()
            uploaded += 1

    print(
        f"[OK] Uploaded {uploaded} objects (skipped {skipped_unchanged} unchanged) to {cdn_base}/{prefix}/ "
        f"(source={health['primary_source']}, rates={len(rates_bytes):,}B, "
        f"summary={len(summary_bytes or b''):,}B, locations={locations_bundle['total_slugs'] if locations_bundle else 0}, "
        f"currencies={len(currency_pages)}, time={health['duration_sec']}s)"
    )

    do_api_token = (os.getenv("DO_API_TOKEN") or "").strip()
    do_cdn_endpoint_id = (os.getenv("DO_CDN_ENDPOINT_ID") or "").strip()
    if do_api_token and do_cdn_endpoint_id:
        purge_targets = [
            rates_key,
            build_object_key(prefix, "bullions/"),
            summary_key,
            locations_key,
            health_key,
            build_object_key(prefix, "bullions/location/delhi/"),
            build_object_key(prefix, "bullions/currency/usd-inr/"),
        ]
        purged = purge_do_cdn_cache(
            api_token=do_api_token,
            endpoint_id=do_cdn_endpoint_id,
            files=purge_targets,
        )
        print(f"[{'OK' if purged else 'WARN'}] DO CDN purge {'requested' if purged else 'failed'}")

    if not args.rates_only:
        mirror_ok, detail = verify_public_cdn_mirror(
            cdn_base, prefix, check_currencies=bool(currency_pages)
        )
        tag = "[OK]" if mirror_ok else "[WARN]"
        print(f"{tag} Mirror check: {detail}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
