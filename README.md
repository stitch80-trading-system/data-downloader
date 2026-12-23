# Data Downloader

[![CI](https://github.com/stitch80-trading-system/data-downloader/actions/workflows/ci.yml/badge.svg?branch=develop)](https://github.com/stitch80-trading-system/data-downloader/actions/workflows/ci.yml)

> [!WARNING]
> **Portfolio project. Not for real trading.**
> This repository is part of a trading system built as a systems-engineering example.
> It is not financial advice and must not be used to trade real money. The strategy it
> implements was reviewed and **failed** its own pre-registered test
> ([review](https://github.com/stitch80-trading-system/docs/blob/main/reports/2026-12-22-ema-wave-go-no-go-review.md)).
> The system only generates signals; it contains no order-execution code. It is provided
> as is, with no warranty, and the author accepts no liability for any use of it.

Python scripts that download Yahoo Finance daily data to CSV and load it into Kafka.

Part of a multi-repository system; the architecture and reports are in the [docs repository](https://github.com/stitch80-trading-system/docs).

## What it does

Venue history for tokenised indices, commodities, stocks and forex is short, so these scripts
load daily bars from Yahoo Finance as a proxy for the underlying asset. The data is kept in its
own topic namespace and labelled `dataSource = "proxy"`, so it cannot be mistaken for data from
a trading venue.

## How it works

```mermaid
flowchart LR
    Y[Yahoo Finance] -- "yfinance, 1d bars" --> D[download_historical.py]
    D --> C[(data/COIN_1d.csv)]
    C --> L[load_to_kafka.py]
    L -- "create missing topic" --> K[(Kafka)]
    L -- "register schema" --> SR[Schema Registry]
    L -- "proxy.yahoo.klines.*" --> K
    K --> P[Processing core]
```

| File | Role |
|---|---|
| `instruments.py` | 34 instruments: 5 index, 6 commodity, 19 stock, 4 forex, with Yahoo tickers |
| `download_historical.py` | One CSV per instrument: `open_time, open, high, low, close, volume, close_time` |
| `load_to_kafka.py` | Loads the CSVs into Kafka in open-time order |

- **Download.** The `yfinance` library, from 2015-01-01 by default. Timestamps are converted to
  epoch milliseconds explicitly and range-checked, because pandas keeps the source resolution
  and an integer division silently produced wrong values.
- **Topics.** `proxy.yahoo.klines.<coin>.1d`, for example `proxy.yahoo.klines.gold.1d`.
  Missing topics are created with 1 partition, replication factor 1 and unlimited retention.
- **Records.** Avro in the Confluent wire format, with the same `HistoricalKlineEvent` fields as
  the exchange loaders. `numberOfTrades` and the quote and taker volumes are zero.
- **Symbols.** The bare name (`GOLD`), not the Hyperliquid form (`xyz:GOLD`). Otherwise proxy
  bars and venue bars of the same asset would share one database key and indicator state.
- **Headers.** `X-Warmup` on every record and `X-Warmup-Reset` on the first of each file.

## Setup and use

Python 3.13 is what CI uses.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python download_historical.py --start 2015-01-01 --output ./data
python load_to_kafka.py --input ./data
```

| Option | Script | Default |
|---|---|---|
| `--coins GOLD AAPL` | both | all |
| `--start` | download | `2015-01-01` |
| `--output` / `--input` | download / load | `./data` |
| `--bootstrap-servers` | load | `localhost:9092` |
| `--schema-registry` | load | `http://localhost:8081` |
| `--topic-prefix` | load | `proxy.yahoo.klines` |

The configuration is command-line options only; there are no environment variables. Loading
needs Kafka and a Confluent Schema Registry, both in the Compose stack of the
[devops repository](https://github.com/stitch80-trading-system/devops).

## Tests

The repository has no automated tests. CI installs the dependencies and checks that the
scripts compile.

## Known limitations

- Proxy bars are not venue prices: they follow exchange trading hours and have weekend gaps,
  while the perpetual contracts trade continuously.
- `close_time` is set to `open_time` plus 24 hours minus 1 ms for every bar.
- Re-running the loader appends to the topic; it does not clear it.
- Records are keyed by open time, not by symbol as in the exchange loaders. This is harmless
  with the 1-partition topics the script creates, but with more partitions a symbol's bars
  would be spread across them. Found by code reading, not reproduced.
- Delivery failures are printed but do not stop the script or change the record count.
- Yahoo Finance is accessed through an unofficial library and can change or rate-limit; its
  data is subject to Yahoo's terms of use.

## License

[MIT](LICENSE)
