<p align="center">
  <img src="icons/icon.svg" alt="Asset Analyzer logo" width="64" height="64" />
</p>

# Asset Analyzer

**Track every asset. Keep every byte local.**

A privacy-first, browser-native portfolio analyzer that calculates mutual-fund-style NAV, canonical 365-day XIRR, benchmark alpha, post-tax returns, and capital allocation insights directly in your browser.

**Live App:** https://dbarochiya.github.io/asset-analyzer/

---

## Privacy & Architecture

Asset Analyzer runs with **zero servers storing your portfolio, zero logins, and zero uploads**:

- **Single-file SPA ([`index.html`](index.html)):** All portfolio math, charts, and import/export logic execute client-side in your browser.
- **Local storage (IndexedDB v2):** Multi-person portfolios and automatic local snapshots stay in your browser's IndexedDB.
- **Direct local backups:** Export and restore full `.json` snapshots or `.xlsx` workbooks straight from your computer (Finder / Files).
- **Offline-capable PWA:** [`sw.js`](sw.js) and [`manifest.webmanifest`](manifest.webmanifest) cache the app shell and runtime dependencies for installable offline use.

### External Reads (Full Transparency)

While your portfolio data never leaves your device, loading the web app performs these external read-only requests:

- **CDN libraries:** Chart.js (`cdn.jsdelivr.net`), SheetJS (`cdn.sheetjs.com`, lazy-loaded only on Excel import/export), and Inter fonts (`fonts.googleapis.com` / `fonts.gstatic.com`).
- **Static market benchmarks:** Weekly [`benchmarks.json`](benchmarks.json) containing historical month-end closes for `Nifty 50`, `Midcap 150`, `Smallcap 250`, `Nasdaq`, and `Gold`, updated automatically by [`.github/workflows/update-benchmarks.yml`](.github/workflows/update-benchmarks.yml) running [`scripts/update_benchmarks.py`](scripts/update_benchmarks.py).
- **Anonymous analytics:** Google Analytics 4 (`G-81P5BT7JY8`) records anonymous UI usage events only (for example, opening Share, launching demo mode, or importing a file) with zero monetary values, zero account names, and zero PII payloads.

---

## Features

- **MF-Style NAV & Canonical XIRR:** Base-100 unitised NAV isolates investment performance from deposit/withdrawal timing, paired with 365-day Excel-parity XIRR, pure-NAV volatility/drawdown statistics, and `EXITED` NAV preservation for closed positions.
- **Unified Performance Matrix (`NAV` | `XIRR` | `Both`):** Compare each account and your combined portfolio across trailing windows against cashflow-matched `Nifty 50`, `Midcap 150`, `Smallcap 250`, `Nasdaq`, `Gold`, and `FD` benchmarks.
- **Interactive Charts & Presentation Tools:** Toggle `▲ Cashflows` deposit/withdrawal markers on Portfolio Value and NAV Progression charts, mask monetary values instantly with `Hide ₹` demo mode, and export snapshots via the `Share` modal (PNG, Text, or PDF).
- **Multi-Person Portfolios & Data Hub:** Switch between isolated local portfolios with `[Portfolio ▾]` and manage import, backup, and restore inside the unified `Data` hub.
- **Cash Reserve / Dry Powder Tracking:** Track external cash accounts separately so idle cash stays visible in total net worth while remaining excluded from invested NAV, XIRR, and correlation metrics.
- **Taxes & Real Returns (`Taxes` tab):** Record annual tax outflows to track Post-Tax & Real (inflation-adjusted) XIRR and opportunity cost against your configured risk-free/FD rate.
- **4-Band `Insights` & Allocation Advisor:** Portfolio-level benchmark verdict, Capital Allocation Advisor (buy/watch/trim/drop signals), pure-NAV correlation matrix, and per-account scorecards.
- **Exit Timing Edge & Safe Editing:** Per-tranche deposit Timing IRR and withdrawal Exit Timing Edge, a Read-Only-locked `Accounts & Data` tab, and a streamlined single-window `+ Add Entry` workflow.

---

## Excel Import Format

Upload an `.xlsx` (or `.xls`) workbook via the app's import screen or `Data` hub — or restore a previously exported `.json` backup.

### Investment Account Sheet (one sheet per account)

| Column | Required | Description |
| :--- | :--- | :--- |
| `Date` | Yes | Entry date (e.g. `YYYY-MM-DD` or Excel date cell). |
| `Cashflow` | Yes | External money moved in (`+` deposit) or out (`-` withdrawal). |
| `Free Cash` | Optional | Uninvested broker/account cash held inside the account. |
| `Invested` | Optional | Current cost basis / invested amount in holdings. |
| `PV` | Yes | Current portfolio value of invested holdings (column name `Portfolio Value` is also accepted). |

### Cash Reserve Sheet

| Column | Required | Description |
| :--- | :--- | :--- |
| `Date` | Yes | Entry date (e.g. `YYYY-MM-DD` or Excel date cell). |
| `Cashflow` | Yes | External money added (`+`) or withdrawn (`-`). |
| `Balance` | Yes | Closing cash balance on that date. |

> **Notes:**
> - Sheet tabs whose names contain `Summary`, `Readme`, `Instructions`, or `Analytics` are skipped automatically.
> - You can also generate a ready-to-fill `.xlsx` template from inside the app or export your existing data to `.json` / `.xlsx` at any time.

---

## Local Development

No build step or backend database is required. Serve the repository locally with Node.js:

```bash
node server.js
```

Then open [http://localhost:8787/](http://localhost:8787/).

---

## Repository Structure

- [`index.html`](index.html) — Self-contained application (HTML, CSS, JS, calculations, and UI)
- [`benchmarks.json`](benchmarks.json) — Static monthly closes for market benchmark indices
- [`scripts/update_benchmarks.py`](scripts/update_benchmarks.py) & [`.github/workflows/update-benchmarks.yml`](.github/workflows/update-benchmarks.yml) — Automated weekly benchmark refresh
- [`sw.js`](sw.js), [`manifest.webmanifest`](manifest.webmanifest), [`icons/`](icons) — PWA offline caching and app icons
- [`server.js`](server.js) — Lightweight local static server for development
- [`legacy/`](legacy/README.md) — Historical offline Python generator superseded by `index.html`

---

## License

Released under the **MIT License**. See [`LICENSE`](LICENSE).
