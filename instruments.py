"""
Instrument mapping between Yahoo Finance tickers and Hyperliquid coin names.

Each entry maps:
  - yfinance: Yahoo Finance symbol for downloading historical data
  - hl_coin: Bare asset name (used in CSV filenames and --coins filters)
  - dex: Hyperliquid builder dex the asset trades on, or None if it has no
    Hyperliquid market (assigned below; add an explicit "dex" key to override)
  - category: Asset class for reporting
  - description: Human-readable name

canonical_coin() returns the Hyperliquid venue identifier: HIP-3 assets carry the
dex prefix on the wire (the API echoes candle.s = "xyz:GOLD", and the realtime
producers publish symbol "XYZ:GOLD"). load_to_kafka.py deliberately does not use
it: Yahoo proxy bars are published under the bare name ("GOLD") so they cannot
collide with venue data.
"""

INSTRUMENTS = [
    # Indices
    {"yfinance": "^GSPC",    "hl_coin": "SP500",      "category": "index",     "description": "S&P 500"},
    {"yfinance": "^NDX",     "hl_coin": "XYZ100",     "category": "index",     "description": "Nasdaq 100"},
    {"yfinance": "^RUT",     "hl_coin": "SMALL2000",  "category": "index",     "description": "Russell 2000"},
    {"yfinance": "^N225",    "hl_coin": "JP225",      "category": "index",     "description": "Nikkei 225"},
    {"yfinance": "EWY",      "hl_coin": "EWY",        "category": "index",     "description": "iShares MSCI South Korea ETF"},

    # Commodities
    {"yfinance": "GC=F",     "hl_coin": "GOLD",       "category": "commodity", "description": "Gold Futures"},
    {"yfinance": "SI=F",     "hl_coin": "SILVER",     "category": "commodity", "description": "Silver Futures"},
    {"yfinance": "CL=F",     "hl_coin": "CL",         "category": "commodity", "description": "WTI Crude Oil"},
    {"yfinance": "BZ=F",     "hl_coin": "BRENTOIL",   "category": "commodity", "description": "Brent Crude Oil"},
    {"yfinance": "NG=F",     "hl_coin": "NATGAS",     "category": "commodity", "description": "Natural Gas"},
    {"yfinance": "HG=F",     "hl_coin": "COPPER",     "category": "commodity", "description": "Copper Futures"},
    # NOTE: PAXG and XAUT are deliberately NOT here. The universe lists them
    # under family=commodity, but they are tokenised-gold *crypto* perps on
    # Binance (contractType PERPETUAL, not TRADIFI_PERPETUAL) — GOLD (GC=F)
    # above is already their Yahoo proxy at the family level. Adding either
    # would double-count the precious-metals family. Do not "fix" this.

    # Stocks — Tech
    {"yfinance": "AAPL",     "hl_coin": "AAPL",       "category": "stock",     "description": "Apple"},
    {"yfinance": "NVDA",     "hl_coin": "NVDA",       "category": "stock",     "description": "NVIDIA"},
    {"yfinance": "MSFT",     "hl_coin": "MSFT",       "category": "stock",     "description": "Microsoft"},
    {"yfinance": "GOOGL",    "hl_coin": "GOOGL",      "category": "stock",     "description": "Alphabet"},
    {"yfinance": "AMD",      "hl_coin": "AMD",        "category": "stock",     "description": "AMD"},
    {"yfinance": "TSM",      "hl_coin": "TSM",        "category": "stock",     "description": "TSMC"},
    {"yfinance": "INTC",     "hl_coin": "INTC",       "category": "stock",     "description": "Intel"},
    {"yfinance": "MU",       "hl_coin": "MU",         "category": "stock",     "description": "Micron Technology"},
    {"yfinance": "SNDK",     "hl_coin": "SNDK",       "category": "stock",     "description": "SanDisk"},

    # Stocks — Consumer/Finance
    {"yfinance": "AMZN",     "hl_coin": "AMZN",       "category": "stock",     "description": "Amazon"},
    {"yfinance": "META",     "hl_coin": "META",       "category": "stock",     "description": "Meta"},
    {"yfinance": "COIN",     "hl_coin": "COIN",       "category": "stock",     "description": "Coinbase"},
    {"yfinance": "BABA",     "hl_coin": "BABA",       "category": "stock",     "description": "Alibaba"},
    {"yfinance": "CRCL",     "hl_coin": "CRCL",       "category": "stock",     "description": "Circle Internet Group"},
    {"yfinance": "HOOD",     "hl_coin": "HOOD",       "category": "stock",     "description": "Robinhood Markets"},

    # Stocks — Auto/Energy/Other
    {"yfinance": "TSLA",     "hl_coin": "TSLA",       "category": "stock",     "description": "Tesla"},
    {"yfinance": "PLTR",     "hl_coin": "PLTR",       "category": "stock",     "description": "Palantir"},
    {"yfinance": "NFLX",     "hl_coin": "NFLX",       "category": "stock",     "description": "Netflix"},
    {"yfinance": "ORCL",     "hl_coin": "ORCL",       "category": "stock",     "description": "Oracle"},

    # Forex
    {"yfinance": "EURUSD=X", "hl_coin": "EUR",        "category": "forex",     "description": "EUR/USD"},
    {"yfinance": "GBPUSD=X", "hl_coin": "GBP",        "category": "forex",     "description": "GBP/USD"},
    {"yfinance": "JPY=X",    "hl_coin": "JPY",        "category": "forex",     "description": "USD/JPY"},
    {"yfinance": "DX-Y.NYB", "hl_coin": "DXY",        "category": "forex",     "description": "US Dollar Index"},
]

# Every instrument above trades on the "xyz" builder dex (verified against
# POST /info {"type": "meta", "dex": "xyz"}), except SMALL2000: Russell 2000
# has no Hyperliquid market and exists only as a Yahoo/backtest symbol.
_NO_HL_MARKET = {"SMALL2000"}
for _inst in INSTRUMENTS:
    _inst.setdefault("dex", None if _inst["hl_coin"] in _NO_HL_MARKET else "xyz")

# Lookup by bare asset name (uppercase), as parsed from CSV filenames.
BY_HL_COIN = {inst["hl_coin"].upper(): inst for inst in INSTRUMENTS}


def canonical_coin(instrument: dict) -> str:
    """Canonical Hyperliquid coin id: "xyz:GOLD" for HIP-3 assets, bare name otherwise."""
    dex = instrument.get("dex")
    return f"{dex}:{instrument['hl_coin']}" if dex else instrument["hl_coin"]
