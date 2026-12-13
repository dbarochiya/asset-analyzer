# Asset Analyzer — Ideas & Backlog

> Living backlog of bugs, parked features, and future ideas. For active tasks, architectural decisions, and session history, see [TASKS.md](TASKS.md).

---

## Bugs & Cleanup

- **[BUG] Google Analytics `gtag.js` script URL mismatch** (`index.html` line 11): `gtag('config', 'G-81P5BT7JY8')` uses the real Measurement ID, but `<script async src="https://www.googletagmanager.com/gtag/js?id=G-XXXXXXXXXX">` still has the placeholder `G-XXXXXXXXXX`.
- **[CLEANUP] Unused `.tranche-card*` CSS** (`index.html`): Leftover styles from commit `497905f` when the Tranche Cards design pivoted to the Tranche Heatmap (`tranche-heatmap`).

---

## Parked Features

- **Google Drive Sync (`feat/google-drive-sync` @ `543cc50`)**: Parked until seamless. Needs:
  1. End-to-end verification of May 7 UX fixes (no auto-popup on refresh, click-to-reconnect, File ID display).
  2. Syncing `portfolio_settings` and `portfolio_tax_data` inside `asset-analyzer-data.json` (currently `localStorage`-only).
  3. Switching `DATA.generated_at` to ISO-8601 for reliable conflict resolution (`new Date(...)`).
  4. Preventing `_loadFromDrive()` → `recalcAll()` → `saveToCache()` from triggering a redundant immediate re-upload.

---

## Ideas & Future Features

### High Priority / Core Experience
- **Project Tracking Page (HTML + Markdown)**: Build a dedicated project tracking page (`tracker.html` / UI) synced with [TASKS.md](TASKS.md) capturing all decisions, task statuses, bugs, and per-session history so AI & human collaborators never lose context.
- **Installable PWA (Progressive Web App)**: Add web app manifest + service worker so Asset Analyzer works installably and offline on desktop & mobile (from session `3c4c93e8`).
- **Global Masked / Demo View**: Toggle to hide/mask all monetary values across the UI so screenshots and demos can be shared safely.
- **Rolling 12-Month XIRR**: Moving 12-month window XIRR to show recent performance rather than cumulative lifetime XIRR.
- **Benchmark XIRR**: *"If I had invested the exact same cashflow dates & amounts in Nifty/Nasdaq, what XIRR would I have gotten?"*

### Portfolio Analytics & Allocation
- **Where Should I Put My Money?**: Allocation advisor based on historical performance, correlation, and current weights.
- **Capital Injection / Removal Markers**: Show deposit/withdrawal events directly on the main Portfolio Value / NAV chart.
- **Withdrawal-Aware Tranche IRR**: Make per-investment IRR useful for partial/full withdrawals and tax-lot tracking.
- **Account Summary Scope**: Revisit whether Account Summary cards belong on Overview or strictly inside individual account tabs.
- **Dynamic Benchmarking**: Allow adding/removing custom benchmark comparisons dynamically.

### Taxes, Inflation & Reporting
- **Estimated Tax at Current Value**: Capital gains tax estimator (`unrealised_gain × tax_rate`, Net PV After Tax, Post-Tax NAV equivalent), plus optional STCG (`15%`) vs. LTCG (`10%`/`12.5%`) split (from `be70375d`).
- **Per-Account Tax Tracking**: Option to track taxes per account rather than only portfolio-wide (from `be70375d`).
- **Inflation-Adjusted NAV Overlay**: Optional real-NAV curve directly on the NAV Progression chart (from `be70375d`).
- **Export to PDF**: Single-page report card with KPIs and charts.

---

## Completed / Previously Analyzed (Moved to Done)

- ~~Monthly returns correctness audit~~ → Fixed to periodic month-over-month % in `recalcRows` / `computeAnalytics` (Mar 20, 2026).
- ~~Placement / visualization of tranche data~~ → Shipped as Tranche Heatmap (`497905f`) & per-account Timing IRR tables.
- ~~Correlation correctness audit~~ → Verified Pearson *r* on periodic monthly returns (`buildCorrelationMatrix`).
- ~~Inflation-Adjusted Returns~~ → Shipped in Global Parameters Bar (`83d9c65`).
