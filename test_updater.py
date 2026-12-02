#!/usr/bin/env python3
"""Unit tests for DigitalOcean Spaces updater and 218.json remote config helper."""

from __future__ import annotations

import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))

from update_bullion_rates import (
    MONO_RATE_RE,
    _compute_location_spreads,
    _sign_spaces_v4,
    build_all_synthetic_currency_pages,
    build_frankfurter_backup_snapshot,
    build_health_report,
    build_ibja_backup_snapshot,
    build_locations_summary_bundle,
    build_object_key,
    get_all_currency_pair_slugs,
    get_unique_location_slugs,
    parse_bullions_html,
    parse_frankfurter_v2_json,
    parse_ibja_html,
    parse_yahoo_chart_json,
    sanitize_currency_html,
    synthesize_location_snapshot,
    validate_locations_bundle,
    validate_rates_snapshot,
)
from update_remote_config import apply_remote_urls


SAMPLE_HTML = """
<html><body>
<script id="bu-data">{
  "place": "India",
  "slug": "india",
  "stamp": "30 Nov 2026, 14:50 IST",
  "cur": {"s": "₹", "w": "rupees"},
  "peak": {"gold": {"low": 50000, "low_d": "2023-01-01", "ath": 135000, "ath_d": "2026-10-20"}},
  "gold": {"pct": 0.42, "rows": [
    {"k": "24K", "p": [12666, 126660, 1266600, 12666000, 393957, 147733]},
    {"k": "22K", "p": [11611, 116110, 1161100, 11611000, 361142, 135428]}
  ]},
  "silver": {"pct": -0.18, "rows": [
    {"k": "Fine", "p": [156, 1560, 15600, 156000, 4852, 1819]}
  ]},
  "series": {
    "gold": [[20000, 115000], [20001, 116000], [20002, 117000]],
    "silver": [[20000, 145000], [20001, 146000]]
  }
}</script>
<section aria-labelledby="live-h">
  <article class="tkt">
    <div class="nm">India Gold Futures (MCX)</div>
    <div class="pr"><small>₹</small>126,500</div>
    <div class="cl up">+500 (+0.40%)</div>
    <div>Low 125,800 High 126,900</div>
    <div>Previous close 126,000</div>
  </article>
  <article class="tkt">
    <div class="nm">US Gold Futures (COMEX)</div>
    <div class="pr"><small>$</small>2,650.25</div>
    <div class="cl dn">−12.50 (−0.47%)</div>
  </article>
</section>
<a class="nr" href="/topics/gold-test/"><img src="/img/test.jpg"/><span class="nrt">Gold Rally Continues<small>30 Nov 2026</small></span></a>
</body></html>
"""

SAMPLE_CURRENCY_HTML = """
<html><head><style>.x{color:red}</style><script>alert(1)</script></head><body>
<h1>USD to INR</h1>
<div class="mono">1 USD = ₹ 92.439 INR</div>
<p class="up">▲ +0.039 (+0.16%) since yesterday</p>
</body></html>
"""


class UpdaterTests(unittest.TestCase):
    def test_parse_bullions_html_24k_tickers_news_and_series(self) -> None:
        snap = parse_bullions_html(
            SAMPLE_HTML, default_slug="india", base_url="https://bullions.co.in"
        )
        self.assertIsNotNone(snap)
        self.assertEqual(snap["gold"]["rows"][0]["k"], "24K")
        self.assertEqual(snap["gold"]["rows"][0]["p"][1], 126660.0)
        self.assertEqual(snap["silver"]["rows"][0]["k"], "Fine")
        self.assertEqual(snap["gold"]["peak"]["ath"], 135000.0)
        self.assertIn("2w", snap["series"]["gold"])
        self.assertEqual(len(snap["series"]["gold"]["2w"]), 3)
        self.assertEqual(snap["tickers"]["mcx_gold"]["price"], 126500.0)
        self.assertEqual(snap["tickers"]["comex_gold"]["change_amt"], -12.5)
        self.assertEqual(
            snap["headlines"][0]["url"], "https://bullions.co.in/topics/gold-test/"
        )

    def test_frankfurter_backup_snapshot(self) -> None:
        snap = build_frankfurter_backup_snapshot(
            {"XAU": 220000.0, "XAG": 2700.0, "USD": 84.5},
            gold_mult=1.18,
            silver_mult=1.24,
        )
        self.assertIsNotNone(snap)
        self.assertTrue(snap["estimated_backup"])
        self.assertGreater(snap["gold"]["rows"][0]["p"][1], 70000.0)
        self.assertGreater(snap["silver"]["rows"][0]["p"][3], 90000.0)
        self.assertIn("comex_gold", snap["tickers"])

    def test_unique_location_and_currency_slugs(self) -> None:
        slugs = get_unique_location_slugs()
        self.assertEqual(len(slugs), len(set(slugs)))
        self.assertIn("dubai", slugs)
        self.assertIn("delhi", slugs)
        self.assertIn("maharashtra", slugs)
        self.assertGreaterEqual(len(slugs), 75)

        pairs = get_all_currency_pair_slugs()
        self.assertEqual(len(pairs), 58)
        self.assertIn("usd-inr", pairs)
        self.assertIn("inr-aed", pairs)

    def test_sanitize_currency_html(self) -> None:
        cleaned = sanitize_currency_html(SAMPLE_CURRENCY_HTML)
        self.assertIsNotNone(cleaned)
        self.assertNotIn("<script>", cleaned)
        self.assertNotIn("<style>", cleaned)
        self.assertIn("1 USD = ₹ 92.439 INR", cleaned)
        self.assertIsNone(sanitize_currency_html("<html><body>404</body></html>"))

    def test_spaces_sigv4_headers_and_key_builder(self) -> None:
        self.assertEqual(build_object_key("appy/", "/bullions/"), "appy/bullions/")
        headers = _sign_spaces_v4(
            method="PUT",
            host="publicassetsdata.sfo3.digitaloceanspaces.com",
            canonical_uri="/appy/live_rates.json",
            region="sfo3",
            access_key="DO_TEST_KEY",
            secret_key="DO_TEST_SECRET",
            extra_headers={"x-amz-acl": "public-read"},
            payload_sha256="0" * 64,
        )
        self.assertIn("AWS4-HMAC-SHA256 Credential=DO_TEST_KEY/", headers["Authorization"])
        self.assertIn("sfo3/s3/aws4_request", headers["Authorization"])

    def test_apply_remote_urls_preserves_list_and_string_data(self) -> None:
        list_doc = json.dumps({"status": 1, "data": [{"id": 218}]}).encode("utf-8")
        out_list, cfg_list = apply_remote_urls(
            list_doc,
            rates_api_url="https://example.com/live_rates.json",
            locations_api_url="https://example.com/live_locations.json",
            bullions_base_url="https://example.com/appy/bullions",
        )
        parsed_list = json.loads(out_list.decode("utf-8"))
        self.assertIsInstance(parsed_list["data"], list)
        self.assertEqual(cfg_list["rates_api_priority"], "primary")
        self.assertEqual(
            parsed_list["data"][0]["bullions_base_url"],
            "https://example.com/appy/bullions",
        )

        str_doc = json.dumps({"status": 1, "data": '[{"id": 218}]'}).encode("utf-8")
        out_str, _ = apply_remote_urls(
            str_doc,
            rates_api_url="https://example.com/live_rates.json",
            locations_api_url="https://example.com/locations_summary.json",
            rates_api_priority="fallback",
            frankfurter_api_url="https://api.frankfurter.dev/v2/rates",
        )
        parsed_str = json.loads(out_str.decode("utf-8"))
        self.assertIsInstance(parsed_str["data"], str)
        decoded = json.loads(parsed_str["data"])[0]
        self.assertEqual(decoded["rates_api_priority"], "fallback")
        self.assertEqual(decoded["frankfurter_api_url"], "https://api.frankfurter.dev/v2/rates")

    def test_ibja_parser_and_backup_snapshot(self) -> None:
        ibja_html = """
        <span id="lblGold999_AM">125292</span>
        <span id="lblGold999_PM">125131</span>
        <span id="lblGold916_PM">114620</span>
        <span id="lblSilver999_PM">152369</span>
        """
        parsed = parse_ibja_html(ibja_html)
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["g999_10g"], 125131.0)
        self.assertEqual(parsed["silver_kg"], 152369.0)

        snap = build_ibja_backup_snapshot(parsed, 1.015, 1.03)
        self.assertIsNotNone(snap)
        self.assertFalse(snap["estimated_backup"])
        ok, msg = validate_rates_snapshot(snap)
        self.assertTrue(ok, msg)

    def test_yahoo_chart_uses_previous_daily_close(self) -> None:
        yahoo_json = json.dumps({
            "chart": {
                "result": [{
                    "meta": {
                        "regularMarketPrice": 3677.7,
                        "chartPreviousClose": 3561.9,
                        "regularMarketDayLow": 3666.4,
                        "regularMarketDayHigh": 3731.3,
                    },
                    "indicators": {"quote": [{"close": [3561.9, 3639.6, 3677.7]}]},
                }]
            }
        })
        tkt = parse_yahoo_chart_json(yahoo_json, "US Gold Futures (COMEX)", "$")
        self.assertIsNotNone(tkt)
        self.assertEqual(tkt["prev_close"], 3639.6)
        self.assertEqual(tkt["change_amt"], 38.1)

    def test_frankfurter_v2_json_and_synthetic_currency_pages(self) -> None:
        v2_raw = json.dumps([
            {"date": "2026-11-29", "base": "INR", "quote": "USD", "rate": 0.0110},
            {"date": "2026-11-30", "base": "INR", "quote": "USD", "rate": 0.0108},
            {"date": "2026-11-30", "base": "INR", "quote": "KWD", "rate": 0.00335},
            {"date": "2026-11-30", "base": "INR", "quote": "XAU", "rate": 0.00000297},
            {"date": "2026-11-30", "base": "INR", "quote": "XAG", "rate": 0.000253},
        ])
        inr_map = parse_frankfurter_v2_json(v2_raw)
        self.assertAlmostEqual(inr_map["USD"], 1.0 / 0.0108, places=3)
        self.assertIn("AED", inr_map)
        self.assertIn("KWD", inr_map)

        pages = build_all_synthetic_currency_pages(inr_map)
        self.assertIn("usd-inr", pages)
        self.assertIn("inr-aed", pages)
        self.assertIn("kwd-inr", pages)
        self.assertIsNotNone(MONO_RATE_RE.search(pages["usd-inr"]))
        self.assertIsNotNone(sanitize_currency_html(pages["usd-inr"]))

    def test_atomic_validation_guard_rejects_bad_data(self) -> None:
        ok_bad_zero, _ = validate_rates_snapshot({"gold": {"rows": [{"k": "24K", "p": [0, 0]}]}})
        self.assertFalse(ok_bad_zero)

        ok_bad_inverted, _ = validate_rates_snapshot({
            "gold": {"rows": [
                {"k": "24K", "p": [10000, 100000]},
                {"k": "22K", "p": [11000, 110000]},
            ]}
        })
        self.assertFalse(ok_bad_inverted)

        ok_few_locs, _ = validate_locations_bundle({"locations": {"delhi": {"gold": {"rows": [{"k": "24K", "p": [12600, 126000]}]}}}})
        self.assertFalse(ok_few_locs)

    def test_location_spread_synthesis_and_summary_bundle(self) -> None:
        india_snap = parse_bullions_html(
            SAMPLE_HTML, default_slug="india", base_url="https://bullions.co.in"
        )
        delhi_snap = json.loads(json.dumps(india_snap))
        delhi_snap["place"] = "Delhi"
        delhi_snap["slug"] = "delhi"
        delhi_snap["gold"]["rows"][0]["p"][1] = 127926.6  # ~1.01x national

        spreads = _compute_location_spreads(
            {"delhi": delhi_snap}, 126660.0, 156000.0, {"XAU": 335000.0, "AED": 25.0}, {}
        )
        self.assertIn("delhi", spreads)
        synth_delhi = synthesize_location_snapshot("delhi", india_snap, {"XAU": 335000.0}, spreads, None)
        self.assertIsNotNone(synth_delhi)
        self.assertGreater(synth_delhi["gold"]["rows"][0]["p"][1], 126660.0)

        synth_dubai = synthesize_location_snapshot("dubai", india_snap, {"XAU": 335000.0, "XAG": 3900.0, "AED": 25.0}, {}, None)
        self.assertIsNotNone(synth_dubai)
        self.assertLess(synth_dubai["gold"]["rows"][0]["p"][1], 1000.0)  # preserves 0.1x Dubai scaling

        bundle = {"locations": {"delhi": delhi_snap, "dubai": synth_dubai}}
        summary = build_locations_summary_bundle(bundle, "bullions.co.in", "2026-11-30T12:00:00Z")
        self.assertEqual(summary["total_slugs"], 2)
        self.assertEqual(summary["locations"]["delhi"]["g24"], 127926.6)
        health = build_health_report(
            status="ok",
            primary_source="bullions.co.in",
            now_iso="2026-11-30T12:00:00Z",
            duration_sec=1.25,
            live_rates=india_snap,
            locations_bundle={"total_slugs": 2, "fresh_count": 1, "synthesized_count": 1, "carried_over_count": 0},
            currency_count=58,
            errors=[],
        )
        self.assertEqual(health["status"], "ok")
        self.assertEqual(health["india_24k_10g"], 126660.0)

    def test_synthetic_currency_history_and_true_inverse_pct(self):
        from update_bullion_rates import build_all_synthetic_currency_pages

        # USD/INR rose +10% (100 -> 110); true inverse INR/USD fell (1/110 - 1/100)/(1/100) = -9.09%
        pages = build_all_synthetic_currency_pages(
            {"USD": 110.0},
            history_anchors={"USD": [("Yesterday", 100.0, 10.0), ("1 year ago", 100.0, 10.0)]},
        )
        self.assertIn("usd-inr", pages)
        self.assertIn("inr-usd", pages)
        self.assertIn("+10.00%", pages["usd-inr"])
        self.assertIn('<table class="bu-tab">', pages["usd-inr"])
        self.assertIn("-9.09%", pages["inr-usd"])
        self.assertNotIn("-10.00%", pages["inr-usd"])

    def test_zero_pct_renders_neutral_arrow(self):
        from update_bullion_rates import build_all_synthetic_currency_pages

        pages = build_all_synthetic_currency_pages(
            {"USD": 90.0},
            history_anchors={"USD": [("Yesterday", 90.0, 0.0), ("1 year ago", 90.0, 0.0)]},
        )
        self.assertIn('class="neutral"', pages["usd-inr"])
        self.assertIn("— 0.0000 (0.00%)", pages["usd-inr"])
        self.assertNotIn("▲ +0.00%", pages["usd-inr"])

    def test_state_payload_uses_health_updated_at_utc(self):
        health = build_health_report(
            status="ok",
            primary_source="bullions.co.in",
            now_iso="2026-12-01T12:00:00Z",
            duration_sec=1.0,
            live_rates={"gold": {"rows": [{"k": "24K", "p": [12600, 126000]}]}},
            locations_bundle={"total_slugs": 0, "fresh_count": 0, "synthesized_count": 0, "carried_over_count": 0},
            currency_count=0,
            errors=[],
        )
        payload = json.dumps(
            {"updated_at": health["updated_at_utc"], "hashes": {"live_rates.json": "abc"}},
            separators=(",", ":"),
        )
        self.assertIn('"updated_at":"2026-12-01T12:00:00Z"', payload)

    def test_cache_control_and_ist_timestamps(self):
        from update_bullion_rates import (
            CACHE_CONTROL_FEED,
            CACHE_CONTROL_HEALTH,
            purge_do_cdn_cache,
        )

        self.assertEqual(CACHE_CONTROL_FEED, "public, max-age=60, must-revalidate")
        self.assertEqual(CACHE_CONTROL_HEALTH, "public, max-age=60, must-revalidate")
        self.assertNotIn("stale-while-revalidate", CACHE_CONTROL_FEED)

        summary = build_locations_summary_bundle({"locations": {}}, "bullions.co.in", "2026-12-02T04:45:00Z")
        self.assertEqual(summary["generated_at_ist"], "2026-12-02 10:15:00 IST")

        pages = build_all_synthetic_currency_pages({"USD": 92.25})
        self.assertIn("IST</p>", pages["usd-inr"])

        self.assertFalse(purge_do_cdn_cache(api_token="", endpoint_id="", files=["appy/live_rates.json"]))


if __name__ == "__main__":
    unittest.main()
