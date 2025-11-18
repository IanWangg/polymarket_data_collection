# Single Market Polymarket CLOB Collector

`single_market_clob_collector.py` captures order book snapshots for a single Polymarket market slug until the market reaches its scheduled settlement time. It reuses the shared `BaseCLOBDataCollector` logic (rate limiting, deduplication, rolling saves) while narrowing the scope to one market that you specify on the command line.

## Requirements

- Python 3.8+
- Dependencies (install with `pip install -r requirements.txt` if you have one, or run the command below):

```bash
pip install py_clob_client pandas pytz requests schedule
```

You also need network access to `https://gamma-api.polymarket.com` and `https://clob.polymarket.com`.

## Usage

```bash
python single_market_clob_collector.py <market-slug> [--data-dir PATH] [--no-compress]
```

### Arguments

- `market_slug` (positional): The Polymarket slug to monitor, e.g. `nba-gsw-orl-2025-11-18` or `bitcoin-up-or-down-on-november-11`.
- `--data-dir PATH`: Directory where CSV/CSV.GZ files are written. Defaults to `./data/single_markets`.
- `--no-compress`: Disable gzip compression (writes `.csv` instead of `.csv.gz`).

### Examples

Collect bitcoin daily market data (compressed output, default directory):

```bash
python single_market_clob_collector.py bitcoin-up-or-down-on-november-11
```

Collect an NBA market, store plain CSVs under a custom folder:

```bash
python single_market_clob_collector.py nba-gsw-orl-2025-11-18 --no-compress --data-dir /tmp/polymarket_runs
```

## What the script does

1. Downloads metadata for the provided slug to determine:
   - Settlement time (`endDate`) in ET
   - CLOB token IDs (up/down)
2. Resumes from any existing files whose names start with the slug (e.g. `nba-gsw-orl-2025-11-18-up.csv.gz`).
3. Schedules a 1-second loop to pull Polymarket CLOB order books for both tokens until the settlement timestamp.
4. Deduplicates snapshots (stores only when timestamps advance).
5. Periodically flushes buffered snapshots, splitting files once they exceed ~200k records.
6. Finalizes remaining data and exits automatically after settlement.

## Output format

- Files live in the `data_dir` you choose.
- Base filenames: `<slug>-up(.csv[.gz])`, `<slug>-down(.csv[.gz])`.
- Rolling files add a `-HHMMSS` suffix when the main file grows too large.
- Columns (one row per price level per timestamp):
  - `timestamp` (Unix ms)
  - `side` (`bid` or `ask`)
  - `price`
  - `size`

## Operational notes

- **Stopping early**: Press `Ctrl+C`. The collector traps the signal, flushes buffers, and exits cleanly.
- **Rate limits**: Built-in limiter honors Polymarket’s 5,000 req / 10 s quota while keeping 1 Hz sampling.
- **Logging**: Console + `clob_collector.log` at INFO level.
- **Retries**: Network/API errors are logged; the loop keeps running unless settlement is reached or a fatal error occurs.

## Troubleshooting

| Symptom | Likely cause | Fix |
| --- | --- | --- |
| Immediate exit with “Missing settlement time” | The slug is invalid or unpublished | Confirm the slug via the Polymarket UI/APIs |
| Collector never stops | Market hasn’t settled yet; `endDate` still in the future | Wait for settlement or stop manually (Ctrl+C) |
| No files written | Network failure or permissions error in `data_dir` | Check logs, ensure the directory exists and is writable |

If you need to extend functionality (e.g., custom naming, alerts), subclass `SingleMarketCLOBDataCollector` or wrap it with your own orchestration logic.

