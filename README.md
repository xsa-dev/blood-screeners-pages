# BLOOD Screeners

[Open the dashboard](https://xsa-dev.github.io/blood-screeners-pages/) · [Release files](https://github.com/xsa-dev/blood-screeners-pages/releases) · [Security](SECURITY.md)

A browser demo of [Blood](https://github.com/anomalyco/blood) compiled to WebAssembly. Compare public USDT futures quotes across Binance, Bybit, Bitget, Gate and Aster. No API keys, account access or order placement.

## Using the demo

- **Arbitrage** groups routes by coin. Select a coin to compare directions, or use **All routes**. A positive 5-second change means the absolute exit spread narrowed.
- **Live** shows the best bid and ask, funding and recent midpoint movement. The contract catalog is a snapshot, not a live listing feed.
- **Demo** replays sample data. **Journal** shows recent signals for the current browser session. Filters persist in local storage. Reset clears the saved filters.

For a purchase on A and a sale on B, entry is `(bid B / ask A - 1) × 100%`. Exit is `(ask B / bid A - 1) × 100%`. Entry requires 2.5–100% for five seconds and a fresh update. An active route closes below 0.5%, not at 0.5%. These are top-of-book observations, not executable returns. Depth, fees, funding and slippage are not included.

## Run locally

This is the public distribution, not the Blood source tree. It contains the HTML, browser bridge, catalog, demo data and a pinned SHA-256 checksum. With Bash, curl, sha256sum and Python 3, run from the repository root:

```bash
digest=$(cut -d' ' -f1 blood.wasm.sha256)
curl -fsSL "https://github.com/xsa-dev/blood-screeners-pages/releases/download/wasm-${digest:0:12}/blood.wasm" -o blood.wasm
sha256sum --strict -c blood.wasm.sha256 && python3 -m http.server 8080 --bind 127.0.0.1
```

Open `http://127.0.0.1:8080/` in a recent browser. The Pages workflow verifies the same release before deploying. A checksum mismatch stops publication.

## Architecture and limits

Blood 0.0.28 targets `wasm32-unknown-unknown`. The module processes exchange frames, manages subscriptions and retries, calculates spreads, and ranks and filters routes. JavaScript bridges browser networking, timers, storage and rendering. The browser handles TLS. Blood is pre-alpha. The scanner can inspect this distribution, not the private source of the compiled module.

Quotes depend on exchange availability and regional access. Browsers can throttle background tabs. Closing the tab stops collection and discards the in-memory journal. No trading service is provided.
