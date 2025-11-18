#!/usr/bin/env python3
"""
Single Market CLOB Data Collector (self-contained)

Collects Polymarket order book snapshots for a single market slug until the
market settles. All required logic (rate limiting, saving, scheduling) is
implemented locally so the script can run without importing clob_utils.py.
"""

import argparse
import json
import logging
import os
import signal
import sys
import threading
import time
from collections import defaultdict, deque
from dataclasses import dataclass, asdict
from datetime import datetime
from typing import Dict, List, Optional, Tuple

import pandas as pd
import pytz
import requests
import schedule
from py_clob_client.client import ClobClient
from py_clob_client.clob_types import BookParams

# --------------------------------------------------------------------------- #
# Logging configuration
# --------------------------------------------------------------------------- #
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler("clob_collector.log"),
        logging.StreamHandler(),
    ],
)
logger = logging.getLogger(__name__)

# --------------------------------------------------------------------------- #
# Constants
# --------------------------------------------------------------------------- #
ET_TIMEZONE = pytz.timezone("US/Eastern")
MAX_REQUESTS_PER_10_SECONDS = 5000
REQUEST_WINDOW_SECONDS = 10
SNAPSHOT_INTERVAL_SECONDS = 1
PERIODIC_SAVE_THRESHOLD = 50
MAX_FILE_SIZE_ESTIMATE = 50000
DYNAMIC_SAVE_SCALING = True
ROLLING_FILE_MAX_RECORDS = 200000


class RateLimiter:
    """Simple sliding-window rate limiter."""

    def __init__(self, max_requests: int, window_seconds: int):
        self.max_requests = max_requests
        self.window_seconds = window_seconds
        self.request_times = deque()
        self.lock = threading.Lock()

    def can_make_request(self) -> bool:
        with self.lock:
            now = time.time()
            while self.request_times and now - self.request_times[0] > self.window_seconds:
                self.request_times.popleft()
            return len(self.request_times) < self.max_requests

    def wait_if_needed(self):
        while not self.can_make_request():
            time.sleep(0.01)

    def record_request(self):
        with self.lock:
            self.request_times.append(time.time())


@dataclass
class MarketInfo:
    crypto: str
    target_datetime: datetime
    up_token_id: str
    down_token_id: str
    market_slug: str
    active_until: datetime
    last_up_timestamp: Optional[str] = None
    last_down_timestamp: Optional[str] = None
    last_up_data: Optional[Dict] = None
    last_down_data: Optional[Dict] = None


class SingleMarketCLOBDataCollector:
    """Self-contained collector for a single Polymarket market."""

    def __init__(self, market_slug: str, data_dir: str = "./data/single_markets", compress: bool = True):
        self.market_slug = market_slug.strip()
        self._slug_prefix = self._sanitize_slug(self.market_slug)
        self.data_dir = data_dir
        self.compress = compress
        self.market_completed = False

        self.client = ClobClient("https://clob.polymarket.com")
        self.rate_limiter = RateLimiter(MAX_REQUESTS_PER_10_SECONDS, REQUEST_WINDOW_SECONDS)

        ok = self.client.get_ok()
        server_time = self.client.get_server_time()
        logger.info("Connected to Polymarket CLOB (ok=%s). Server time: %s", ok, server_time)

        self.active_markets: Dict[str, MarketInfo] = {}
        self.market_data: Dict[str, Dict[str, List[Dict]]] = defaultdict(lambda: defaultdict(list))

        self.running = False
        self.shutdown_event = threading.Event()
        self.scheduler = schedule.Scheduler()

        os.makedirs(self.data_dir, exist_ok=True)

    # ------------------------------------------------------------------ #
    # Helper utilities
    # ------------------------------------------------------------------ #
    def _sanitize_slug(self, slug: str) -> str:
        return "".join(c if c.isalnum() or c in ("-", "_") else "_" for c in slug.lower())

    def _infer_crypto_from_slug(self) -> str:
        return self.market_slug.split("-")[0]

    def get_current_datetime_et(self) -> datetime:
        return datetime.now(ET_TIMEZONE)

    def get_market_url(self, market_slug: str) -> str:
        return f"https://gamma-api.polymarket.com/events/slug/{market_slug}"

    def get_clob_token_ids(self, market_slug: str) -> Tuple[str, str]:
        url = self.get_market_url(market_slug)
        response = requests.get(url, timeout=10)
        response.raise_for_status()
        data = response.json()
        markets = data.get("markets", [])
        if not markets:
            raise ValueError(f"No markets array in API response for {market_slug}")
        clob_ids = json.loads(markets[0]["clobTokenIds"])
        return clob_ids[0], clob_ids[1]

    def _get_market_metadata(self) -> Dict:
        url = self.get_market_url(self.market_slug)
        response = requests.get(url, timeout=10)
        response.raise_for_status()
        return response.json()

    def _parse_iso_to_et(self, iso_string: str) -> datetime:
        dt = datetime.fromisoformat(iso_string.replace("Z", "+00:00"))
        return dt.astimezone(ET_TIMEZONE)

    def _build_market_info(self) -> MarketInfo:
        metadata = self._get_market_metadata()
        markets = metadata.get("markets", [])
        if not markets:
            raise ValueError(f"No markets found for slug {self.market_slug}")

        market_payload = markets[0]
        settlement_iso = market_payload.get("endDate") or metadata.get("endDate")
        if not settlement_iso:
            raise ValueError(f"Missing settlement time for {self.market_slug}")

        settlement_dt = self._parse_iso_to_et(settlement_iso)
        up_token_id, down_token_id = self.get_clob_token_ids(self.market_slug)

        return MarketInfo(
            crypto=self._infer_crypto_from_slug(),
            target_datetime=settlement_dt,
            up_token_id=up_token_id,
            down_token_id=down_token_id,
            market_slug=self.market_slug,
            active_until=settlement_dt,
        )

    def get_last_timestamp_from_csv(self, filepath: str) -> Optional[str]:
        if not os.path.exists(filepath):
            return None
        compression = "gzip" if filepath.endswith(".gz") else None
        try:
            df = pd.read_csv(filepath, compression=compression)
            if df.empty:
                return None
            return str(df["timestamp"].max())
        except Exception as exc:
            logger.warning("Error reading timestamp from %s: %s", filepath, exc)
            return None

    def _get_latest_timestamp_from_files(self, file_paths: List[str]) -> Optional[str]:
        latest = None
        for path in file_paths:
            ts = self.get_last_timestamp_from_csv(path)
            if ts and (latest is None or int(ts) > int(latest)):
                latest = ts
        return latest

    def order_book_changed(self, current_data: Dict, last_data: Optional[Dict]) -> bool:
        if last_data is None:
            return True
        return current_data.get("timestamp") != last_data.get("timestamp")

    # ------------------------------------------------------------------ #
    # Data persistence helpers
    # ------------------------------------------------------------------ #
    def check_existing_data(self, market: MarketInfo) -> MarketInfo:
        import glob

        base_path = os.path.join(self.data_dir, self._slug_prefix)
        up_files = glob.glob(f"{base_path}-up*.csv*")
        down_files = glob.glob(f"{base_path}-down*.csv*")

        market.last_up_timestamp = self._get_latest_timestamp_from_files(up_files)
        market.last_down_timestamp = self._get_latest_timestamp_from_files(down_files)

        if market.last_up_timestamp or market.last_down_timestamp:
            logger.info(
                "Resuming collection for %s (up_ts=%s, down_ts=%s)",
                market.market_slug,
                market.last_up_timestamp,
                market.last_down_timestamp,
            )
        return market

    def _get_file_path_with_rolling(self, side: str) -> str:
        extension = ".csv.gz" if self.compress else ".csv"
        filename = f"{self._slug_prefix}-{side}{extension}"
        return os.path.join(self.data_dir, filename)

    def _get_next_rolling_file_path(self, side: str) -> str:
        extension = ".csv.gz" if self.compress else ".csv"
        time_suffix = self.get_current_datetime_et().strftime("%H%M%S")
        filename = f"{self._slug_prefix}-{side}-{time_suffix}{extension}"
        return os.path.join(self.data_dir, filename)

    # ------------------------------------------------------------------ #
    # Collection logic
    # ------------------------------------------------------------------ #
    def update_active_markets(self):
        if self.market_completed:
            return

        try:
            market_info = self._build_market_info()
        except Exception as exc:
            logger.error("Failed to prepare market %s: %s", self.market_slug, exc)
            return

        now = self.get_current_datetime_et()
        if now >= market_info.active_until:
            logger.info("Market %s already settled at %s", self.market_slug, market_info.active_until)
            self.market_completed = True
            self.shutdown_event.set()
            return

        if self.market_slug not in self.active_markets:
            market_info = self.check_existing_data(market_info)
            self.active_markets[self.market_slug] = market_info
            logger.info("Tracking market %s (settles at %s)", self.market_slug, market_info.active_until)
        else:
            self.active_markets[self.market_slug].active_until = market_info.active_until

    def collect_order_book_snapshot(self, market: MarketInfo) -> Tuple[Dict, Dict]:
        try:
            self.rate_limiter.wait_if_needed()
            book_params = [
                BookParams(token_id=market.up_token_id),
                BookParams(token_id=market.down_token_id),
            ]
            books = self.client.get_order_books(book_params)
            self.rate_limiter.record_request()
            return asdict(books[0]), asdict(books[1])
        except Exception as exc:
            logger.error("Failed to collect order book for %s: %s", market.market_slug, exc)
            raise

    def collect_all_markets_data(self):
        current_time = self.get_current_datetime_et()

        for slug, market in list(self.active_markets.items()):
            if current_time >= market.active_until:
                logger.info("Market %s has closed", slug)
                self.finalize_market(slug)
                del self.active_markets[slug]
                self.market_completed = True
                self.shutdown_event.set()
                continue

            try:
                up_snapshot, down_snapshot = self.collect_order_book_snapshot(market)

                if (
                    market.last_up_timestamp is None
                    or int(up_snapshot["timestamp"]) > int(market.last_up_timestamp)
                ) and self.order_book_changed(up_snapshot, market.last_up_data):
                    self.market_data[slug]["up"].append(up_snapshot)
                    market.last_up_data = up_snapshot.copy()

                if (
                    market.last_down_timestamp is None
                    or int(down_snapshot["timestamp"]) > int(market.last_down_timestamp)
                ) and self.order_book_changed(down_snapshot, market.last_down_data):
                    self.market_data[slug]["down"].append(down_snapshot)
                    market.last_down_data = down_snapshot.copy()

            except Exception as exc:
                logger.error("Failed to collect data for %s: %s", slug, exc)

    # ------------------------------------------------------------------ #
    # Saving logic
    # ------------------------------------------------------------------ #
    def save_market_data_incremental(self, slug: str, side: str, snapshots: List[Dict]):
        if not snapshots:
            return

        market_info = self.active_markets.get(slug)
        if not market_info:
            return

        rows = []
        for snapshot in snapshots:
            timestamp_str = snapshot["timestamp"]
            for bid in snapshot["bids"]:
                rows.append(
                    {
                        "timestamp": timestamp_str,
                        "side": "bid",
                        "price": float(bid["price"]),
                        "size": float(bid["size"]),
                    }
                )
            for ask in snapshot["asks"]:
                rows.append(
                    {
                        "timestamp": timestamp_str,
                        "side": "ask",
                        "price": float(ask["price"]),
                        "size": float(ask["size"]),
                    }
                )

        if not rows:
            return

        df = pd.DataFrame(rows)
        base_path = self._get_file_path_with_rolling(side)
        compression = "gzip" if self.compress else None

        if os.path.exists(base_path):
            try:
                existing_df = pd.read_csv(base_path, compression=compression)
                total_records = len(existing_df) + len(df)

                if total_records > ROLLING_FILE_MAX_RECORDS:
                    base_path = self._get_next_rolling_file_path(side)
                    df.to_csv(base_path, compression=compression, index=False)
                    logger.info("Created new rolling file %s with %d records", base_path, len(rows))
                else:
                    combined_df = pd.concat([existing_df, df], ignore_index=True)
                    combined_df.to_csv(base_path, compression=compression, index=False)
                    logger.info("Appended %d records to %s", len(rows), base_path)
            except Exception as exc:
                logger.error("Error appending to %s: %s", base_path, exc)
                fallback = self._get_next_rolling_file_path(side)
                df.to_csv(fallback, compression=compression, index=False)
                logger.info("Created fallback rolling file %s with %d records", fallback, len(rows))
        else:
            df.to_csv(base_path, compression=compression, index=False)
            logger.info("Created %s with %d records", base_path, len(rows))

        if side == "up":
            market_info.last_up_data = snapshots[-1].copy()
        else:
            market_info.last_down_data = snapshots[-1].copy()

    def periodic_save(self):
        threading.Thread(target=self._do_periodic_save, daemon=True).start()

    def _do_periodic_save(self):
        saved_count = 0
        for slug, market_data in list(self.market_data.items()):
            for side in ("up", "down"):
                snapshots = market_data[side]
                threshold = self._calculate_dynamic_threshold(side, len(snapshots))
                if len(snapshots) >= threshold:
                    to_save = snapshots[:-1]
                    self.market_data[slug][side] = snapshots[-1:]
                    self.save_market_data_incremental(slug, side, to_save)
                    saved_count += len(to_save)
        if saved_count:
            logger.info("Periodic save flushed %d snapshots", saved_count)

    def _calculate_dynamic_threshold(self, side: str, current_snapshots: int) -> int:
        if not DYNAMIC_SAVE_SCALING:
            return PERIODIC_SAVE_THRESHOLD

        filepath = self._get_file_path_with_rolling(side)
        existing_records = 0
        if os.path.exists(filepath):
            try:
                file_size = os.path.getsize(filepath)
                existing_records = int(file_size / 25)
            except OSError:
                existing_records = 0

        if existing_records > MAX_FILE_SIZE_ESTIMATE:
            return max(10, PERIODIC_SAVE_THRESHOLD // 4)
        if existing_records > MAX_FILE_SIZE_ESTIMATE // 2:
            return max(20, PERIODIC_SAVE_THRESHOLD // 2)
        return PERIODIC_SAVE_THRESHOLD

    def finalize_market(self, slug: str):
        if slug not in self.market_data:
            logger.warning("No data to finalize for %s", slug)
            return

        for side in ("up", "down"):
            snapshots = self.market_data[slug][side]
            if snapshots:
                self.save_market_data_incremental(slug, side, snapshots)

        del self.market_data[slug]

    # ------------------------------------------------------------------ #
    # Execution control
    # ------------------------------------------------------------------ #
    def run_collection_loop(self):
        logger.info("Starting single-market data collection loop")
        self.scheduler.every(5).minutes.do(self.update_active_markets)
        self.scheduler.every(SNAPSHOT_INTERVAL_SECONDS).seconds.do(self.collect_all_markets_data)
        self.scheduler.every(2).minutes.do(self.periodic_save)

        self.update_active_markets()

        while not self.shutdown_event.is_set():
            try:
                self.scheduler.run_pending()
                time.sleep(0.01)
            except Exception as exc:
                logger.error("Error in collection loop: %s", exc)
                time.sleep(1)

        logger.info("Collection loop exited")

    def start(self):
        if self.running:
            logger.warning("Collector already running")
            return

        self.running = True
        self.shutdown_event.clear()

        logger.info("Starting collector for %s", self.market_slug)
        self.collection_thread = threading.Thread(target=self.run_collection_loop)
        self.collection_thread.daemon = True
        self.collection_thread.start()

        signal.signal(signal.SIGINT, self.signal_handler)
        signal.signal(signal.SIGTERM, self.signal_handler)

        try:
            while self.running and self.collection_thread.is_alive():
                self.collection_thread.join(timeout=1)
        except KeyboardInterrupt:
            pass
        finally:
            self.stop()

    def stop(self):
        if not self.running:
            return

        logger.info("Stopping collector for %s", self.market_slug)
        self.running = False
        self.shutdown_event.set()

        if self.market_slug in self.active_markets:
            self.finalize_market(self.market_slug)

        if hasattr(self, "collection_thread"):
            self.collection_thread.join(timeout=10)

        logger.info("Collector stopped")

    def signal_handler(self, signum, frame):
        logger.info("Received signal %s, shutting down", signum)
        self.stop()
        sys.exit(0)


def parse_args():
    parser = argparse.ArgumentParser(description="Collect Polymarket CLOB data for a single market until settlement time.")
    parser.add_argument("market_slug", help="Market slug to monitor (e.g. 'nba-gsw-orl-2025-11-18')")
    parser.add_argument(
        "--data-dir",
        default="./data/single_markets",
        help="Directory where CSV files should be stored (default: %(default)s)",
    )
    parser.add_argument(
        "--no-compress",
        action="store_true",
        help="Disable gzip compression (saves .csv instead of .csv.gz)",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    compress = not args.no_compress

    collector = SingleMarketCLOBDataCollector(
        market_slug=args.market_slug,
        data_dir=args.data_dir,
        compress=compress,
    )

    try:
        collector.start()
    except Exception as exc:
        logger.error("Fatal error while collecting %s: %s", args.market_slug, exc)
        collector.stop()
        sys.exit(1)


if __name__ == "__main__":
    main()