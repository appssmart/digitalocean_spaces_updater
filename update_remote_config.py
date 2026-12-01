#!/usr/bin/env python3
"""Safely update appy/218.json (or google.json) to point the live Android app to
DigitalOcean Spaces without breaking its {"data": [{...}]} format.

Features:
- Saves a private timestamped rollback backup before modifying the live file.
- Verifies live_rates.json and (when enabling full mirror mode) tests trailing-slash
  CDN paths (/bullions/, /bullions/location/delhi/, /bullions/currency/usd-inr/)
  before setting bullions_base_url so live app users can never see broken screens.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from update_bullion_rates import (  # noqa: E402
    DEFAULT_FRANKFURTER_V2_URL,
    DEFAULT_SPACES_BUCKET,
    DEFAULT_SPACES_PREFIX,
    DEFAULT_SPACES_REGION,
    build_object_key,
    fetch_http_bytes,
    spaces_get_bytes,
    spaces_put_bytes,
    verify_public_cdn_mirror,
)


def apply_remote_urls(
    raw_config_bytes: bytes,
    *,
    rates_api_url: str,
    locations_api_url: str,
    rates_api_priority: str = "primary",
    bullions_base_url: str = "",
    frankfurter_api_url: str = "",
) -> tuple[bytes, dict]:
    """Safely inject remote switchboard keys into data[0], preserving list vs string type."""
    outer = json.loads(raw_config_bytes.decode("utf-8"))
    if not isinstance(outer, dict) or "data" not in outer:
        raise ValueError("Expected root JSON object containing 'data' field.")

    raw_data = outer["data"]
    was_string = isinstance(raw_data, str)
    if was_string:
        inner = json.loads(raw_data)
    elif isinstance(raw_data, list):
        inner = raw_data
    else:
        raise ValueError("Expected 'data' to be a JSON array or JSON array string.")

    if not isinstance(inner, list) or not inner or not isinstance(inner[0], dict):
        raise ValueError("Expected 'data' to decode into a non-empty JSON array of objects.")

    cfg = inner[0]
    cfg["rates_api_url"] = rates_api_url
    if locations_api_url:
        cfg["locations_api_url"] = locations_api_url
    cfg["rates_api_priority"] = rates_api_priority
    if bullions_base_url:
        cfg["bullions_base_url"] = bullions_base_url
    if frankfurter_api_url:
        cfg["frankfurter_api_url"] = frankfurter_api_url

    if was_string:
        outer["data"] = json.dumps(inner, ensure_ascii=False, separators=(",", ":"))
        verified = json.loads(outer["data"])
    else:
        outer["data"] = inner
        verified = outer["data"]

    if verified[0].get("rates_api_url") != rates_api_url:
        raise RuntimeError("Round-trip validation failed for rates_api_url.")

    encoded = (json.dumps(outer, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    return encoded, cfg


def _process_single_config(
    config_file: str,
    *,
    args: argparse.Namespace,
    region: str,
    bucket: str,
    prefix: str,
    access_key: str,
    secret_key: str,
    cdn_base: str,
    rates_api_url: str,
    locations_api_url: str,
    bullions_base_url: str,
    frankfurter_api_url: str,
) -> int:
    config_key = build_object_key(prefix, config_file)
    if args.in_file:
        raw_bytes = Path(args.in_file).read_bytes()
    elif access_key and secret_key:
        raw_bytes = spaces_get_bytes(
            bucket=bucket,
            region=region,
            object_key=config_key,
            access_key=access_key,
            secret_key=secret_key,
        )
        if raw_bytes is None:
            raise RuntimeError(f"Object {config_key} was not found in Spaces.")
    else:
        raw_bytes = fetch_http_bytes(f"{cdn_base}/{config_key}", timeout=15, retries=1)

    updated_bytes, cfg = apply_remote_urls(
        raw_bytes,
        rates_api_url=rates_api_url,
        locations_api_url=locations_api_url,
        rates_api_priority=args.priority,
        bullions_base_url=bullions_base_url,
        frankfurter_api_url=frankfurter_api_url,
    )

    if args.dry_run:
        out_path = Path(args.out_file)
        if args.config_file.strip().lower() in ("both", "all"):
            out_path = out_path.parent / f"{Path(config_file).stem}.updated.json"
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_bytes(updated_bytes)
        print(f"[DRY-RUN] Wrote validated {config_file} to {out_path} ({len(updated_bytes):,} bytes)")
        print(f"  rates_api_url      = {cfg.get('rates_api_url')}")
        print(f"  locations_api_url  = {cfg.get('locations_api_url')}")
        print(f"  rates_api_priority = {cfg.get('rates_api_priority')}")
        print(f"  frankfurter_api_url= {cfg.get('frankfurter_api_url', '(unchanged)')}")
        print(f"  bullions_base_url  = {cfg.get('bullions_base_url', '(unchanged)')}")
        return 0

    if raw_bytes != updated_bytes:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        stem = Path(config_file).stem
        backup_key = build_object_key(prefix, f"{stem}_backup_{stamp}.json")
        spaces_put_bytes(
            bucket=bucket,
            region=region,
            object_key=backup_key,
            body=raw_bytes,
            access_key=access_key,
            secret_key=secret_key,
            cache_control="private, max-age=0",
            acl="private",
        )
        print(f"[BACKUP] Saved private rollback copy to s3://{bucket}/{backup_key}")

    cdn_url = spaces_put_bytes(
        bucket=bucket,
        region=region,
        object_key=config_key,
        body=updated_bytes,
        access_key=access_key,
        secret_key=secret_key,
        cache_control="public, max-age=60",
        acl="public-read",
    )
    print(f"[OK] Updated {cdn_url} ({len(updated_bytes):,} bytes)")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Safely update appy/218.json and/or google.json with Spaces URLs."
    )
    parser.add_argument(
        "--config-file",
        default="both",
        help="Remote config filename under Spaces prefix ('both', '218.json', or 'google.json'; default: both).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Write validated updated config locally without uploading.",
    )
    parser.add_argument(
        "--in-file",
        default="",
        help="Optional local JSON path instead of downloading from Spaces.",
    )
    parser.add_argument(
        "--out-file",
        default="./out/218.updated.json",
        help="Output path used with --dry-run.",
    )
    parser.add_argument(
        "--priority",
        default="primary",
        choices=("primary", "fallback"),
        help="Value for rates_api_priority (default: primary).",
    )
    parser.add_argument(
        "--switch-bullions-base",
        action="store_true",
        help="Also point bullions_base_url to the Spaces mirror after live CDN probe passes.",
    )
    parser.add_argument(
        "--skip-mirror-check",
        action="store_true",
        help="Allow setting bullions_base_url in --dry-run without live CDN probe.",
    )
    parser.add_argument(
        "--no-frankfurter-v2",
        action="store_true",
        help="Skip setting frankfurter_api_url to Frankfurter v2.",
    )
    args = parser.parse_args()

    region = (os.getenv("SPACES_REGION") or DEFAULT_SPACES_REGION).strip()
    bucket = (os.getenv("SPACES_BUCKET") or DEFAULT_SPACES_BUCKET).strip()
    prefix = (os.getenv("SPACES_PREFIX") or DEFAULT_SPACES_PREFIX).strip()
    access_key = (os.getenv("SPACES_KEY") or "").strip()
    secret_key = (os.getenv("SPACES_SECRET") or "").strip()

    if not args.dry_run and (not access_key or not secret_key):
        print(
            "ERROR: SPACES_KEY and SPACES_SECRET environment variables are required to upload.",
            file=sys.stderr,
        )
        return 2

    cdn_base = f"https://{bucket}.{region}.cdn.digitaloceanspaces.com"
    rates_api_url = f"{cdn_base}/{build_object_key(prefix, 'live_rates.json')}"
    locations_api_url = f"{cdn_base}/{build_object_key(prefix, 'locations_summary.json')}"
    frankfurter_api_url = "" if args.no_frankfurter_v2 else DEFAULT_FRANKFURTER_V2_URL

    bullions_base_url = ""
    if args.switch_bullions_base:
        candidate_base = f"{cdn_base}/{build_object_key(prefix, 'bullions')}"
        if args.skip_mirror_check and args.dry_run:
            bullions_base_url = candidate_base
        else:
            ok, msg = verify_public_cdn_mirror(cdn_base, prefix)
            if ok:
                bullions_base_url = candidate_base
                print(f"[OK] {msg}")
            else:
                print(
                    f"[WARN] Full CDN mirror check did not pass ({msg}). "
                    "Keeping existing bullions_base_url safe while switching live_rates.json.",
                    file=sys.stderr,
                )

    targets = (
        ["google.json", "218.json"]
        if args.config_file.strip().lower() in ("both", "all")
        else [args.config_file.strip()]
    )
    for target in targets:
        rc = _process_single_config(
            target,
            args=args,
            region=region,
            bucket=bucket,
            prefix=prefix,
            access_key=access_key,
            secret_key=secret_key,
            cdn_base=cdn_base,
            rates_api_url=rates_api_url,
            locations_api_url=locations_api_url,
            bullions_base_url=bullions_base_url,
            frankfurter_api_url=frankfurter_api_url,
        )
        if rc != 0:
            return rc
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
