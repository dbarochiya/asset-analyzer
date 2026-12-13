# Asset Analyzer — Project Tracker & Decision Log

> **Single Source of Truth for AI & Human Navigation.**
> Keep this file updated whenever decisions are made, tasks change state, bugs are found, or sessions conclude so no context is ever lost across chats.

---

## 1. Current Project Snapshot

- **Repository:** `https://github.com/dbarochiya/asset-analyzer.git`
- **Live Site (GitHub Pages):** `https://dbarochiya.github.io/asset-analyzer/` (deployed from `main`)
- **Active Branch (`main`):** `83d9c65` — includes Global Parameters Bar (`Safe Return Rate`, `Inflation Rate`) & `🧾 Taxes` tab.
- **Parked Branches (Local Only):**
  - `feat/google-drive-sync` (`543cc50`) — Google Drive Sync via GIS (parked until seamless).
  - `docs/ideas-backlog` (`59cce20`) — Superseded once merged/captured into `IDEAS.md` & `TASKS.md`.
- **Architecture:** 100% browser-native, single-file SPA ([index.html](index.html)) using Chart.js, SheetJS, and `localStorage` (`portfolio_data`, `portfolio_active_accounts`, `portfolio_settings`, `portfolio_tax_data`).
- **Legacy / Supporting Files:** [parse_data.py](parse_data.py), [server.js](server.js) (`http://localhost:8787`), [data.json](data.json), [raw-data.xlsx](raw-data.xlsx), [self-evaluation /20-03-2026.md](self-evaluation%20/20-03-2026.md).

---

## 2. Active Task & Bug Board

| ID | Type | Title | Status | Source | Notes / Pointer |
|---|---|---|---|---|---|
| `BUG-01` | Bug | Fix Google Analytics script URL (`G-XXXXXXXXXX` → `G-81P5BT7JY8`) | `TODO` | `a8a47baf` | [index.html](index.html#L11) (`gtag('config')` on L17 is `G-81P5BT7JY8`, `<script src>` on L11 still has placeholder) |
| `TASK-01` | Task | Build dedicated Project Tracking Page (HTML + Markdown) | `IN PROGRESS` | `121005cb` | `TASKS.md` + `IDEAS.md` established; HTML project management view (`tracker.html` or linked page) next |
| `TASK-02` | Task | Clean up unused `.tranche-card*` CSS rules | `TODO` | `2a306b61` | Leftover from `497905f` pivot to Tranche Heatmap |
| `PARK-01` | Feature | Seamless Google Drive Sync (`DriveSync`) | `PARKED` | `1c195ce4` | On branch `feat/google-drive-sync` (`543cc50`); needs refresh test, ISO-8601 `generated_at`, settings/tax sync, and no re-upload on load |
| `IDEA-01` | Feature | Installable PWA (offline desktop/mobile support) | `BACKLOG` | `3c4c93e8` | Manifest + Service Worker |
| `IDEA-02` | Feature | Global Masked / Demo View (hide all numbers for screenshots) | `BACKLOG` | `docs/ideas-backlog` | — |
| `IDEA-03` | Feature | Estimated Unrealised Capital Gains Tax (flat / STCG-LTCG) & Per-Account Taxes | `BACKLOG` | `be70375d` | Unbuilt Section D & open questions from `be70375d` |
| `IDEA-04` | Feature | Rolling 12-Month XIRR, Benchmark XIRR, Dynamic Benchmarking, PDF Export | `BACKLOG` | `IDEAS.md` | See [IDEAS.md](IDEAS.md) |
| `IDEA-05` | Feature | Withdrawal-Aware Tranche IRR, Capital Markers on PV Chart, Allocation Advisor | `BACKLOG` | `IDEAS.md` | See [IDEAS.md](IDEAS.md) |

---

## 3. Feature Completion Status (on `main` @ `83d9c65`)

| Area | Status | Notes |
|---|---|---|
| Core Calculation Engine (`recalcRows`, `computeAnalytics`, `calcXIRR`, `calcCombinedRows`) | ✅ Live | Base-100 MF-style NAV, XIRR, periodic monthly returns, drawdown, volatility, dynamic RFR Sharpe ratio |
| Welcome Overlay & Excel/JSON Round-Trip (`useSampleData`, `processFile`, `exportExcel`, `downloadJSON`) | ✅ Live | Embedded sample data, drag-and-drop import, template download, full JSON state backup including settings & taxes |
| Overview Charts & Allocation (`buildKPIs`, `buildCharts`, `buildConcentration`, `buildNavReturns`) | ✅ Live | 6 KPI cards (with Real XIRR & Real CAGR), Allocation donut, Performance Matrix, PV + Invested toggle, full-width NAV & XIRR, Monthly Returns, Stacked Gains |
| Account Comparison, Correlation & Tranches (`buildCompare`, `buildCorrelationMatrix`, `buildCombinedTrancheCards`) | ✅ Live | Account cards with live Sharpe updates, Pearson *r* heatmap, combined Tranche Heatmap, Monthly/Annual table toggle (`Annual` default) |
| Global Parameters Bar (`#settingsBar`, `loadSettings`, `onSettingChange`) | ✅ Live | Visible across tabs; defaults `Safe Return Rate = 7%` (honors `0%`), `Inflation Rate = 0%` |
| Taxes Tab (`🧾 Taxes`, `buildTaxTab`) | ✅ Live | Yearly tax input table, Coverage Ratio badge, Net Gain After Tax, Post-Tax XIRR & Real Post-Tax XIRR, Tax Opportunity Cost, Annual Gains vs Taxes chart, cumulative Post-Tax NAV Progression |
| Google Analytics (`gtag.js`) | ⚠️ Partial | Measurement ID set on L17, script tag URL on L11 still has `G-XXXXXXXXXX` (`BUG-01`) |

---

## 4. Key Architecture & Product Decisions

| Date | Decision | Rationale |
|---|---|---|
| **2026-03-19** | Migrate from Python/Node server to 100% browser-native SPA (`index.html`) | Zero install, privacy-first (`localStorage`), direct SheetJS Excel round-trip, easy static hosting |
| **2026-03-20** | Fix analytics to use periodic month-over-month returns instead of cumulative `returns_pct` | Cumulative returns broke Avg Monthly Return, Volatility, Best/Worst Month, and Consecutive Negative Months (see [20-03-2026.md](self-evaluation%20/20-03-2026.md)) |
| **2026-03-23** | Replace fabricated FIFO tranche P&L with honest **Timing IRR** | Without trade-lot data, FIFO profit didn't reconcile with portfolio totals; `(NAV_now / NAV_at_buy)^(1/years) - 1` is provable |
| **2026-03-23** | Embed sample data in `index.html` + Welcome Overlay instead of auto-fetching `data.json` | Eliminates `fetch('data.json')` failures & avoids mixing demo data on first visit; brand as **Asset Analyzer** |
| **2026-03-29** | Side-by-side Allocation + Performance Matrix, full-width XIRR, `Show Invested` toggle, Tranche Heatmap, `Annual` default table | Reduces clutter, pairs time-weighted & money-weighted views, and avoids dense per-tranche card bloat |
| **2026-12-13** | Park `DriveSync` on `feat/google-drive-sync`; ship Global Parameters + Taxes cleanly on `main` | Separates incomplete auth/sync edge cases from complete, verified Real & Post-Tax analytics; models multi-year Post-Tax NAV via persistent `taxFactor` |
| **2026-12-14** | Standardize repo git identity (`dbarochiya`) & consolidate all project knowledge into `TASKS.md` + `IDEAS.md` | Enables retiring old `analyzer` / `asset-analyzer` chat sessions without losing history or pending ideas |

---

## 5. Session & Commit History

### Archived `asset-analyzer` / Predecessor Sessions
- **`f5cc3947-482f-4a47-ae18-3e7dd1f8fe09`** *(Nov 22, 2025 → Mar 23, 2026, Archived)* — Early *VibeInvesting* prototype artifacts; later handled Welcome Overlay, embedded sample data, compact UI/tables, and **Asset Analyzer** rebranding (`8a7c785`).
- **`11948374-8b43-4f5a-832a-d010474f0fbf`** *(Mar 19–23, 2026, Archived)* — Built stateless V6 engine, [20-03-2026.md](self-evaluation%20/20-03-2026.md) math evaluation & fixes, Concentration Donut, Sharpe Ratio, Annual View, and honest Timing IRR.
- **`8b467504-4657-4d55-8414-9c999bdfb2ca`** *(May 6, 2026, Archived)* — Errored turn during Drive Sync exploration.
- **`1c195ce4-6265-4e77-99b5-eb70b3e4b8f3`** *(May 6–7, 2026, Archived)* — Built `DriveSync` (GIS OAuth + Drive JSON sync); now parked on branch `feat/google-drive-sync` (`543cc50`).

### Earlier `"analyzer"` Project Sessions (`proj=1830d83a-a756-400d-817f-156c12c37e49`)
- **`3c4c93e8-306a-4b38-862f-463b3870ebc7`** *(Mar 23, 2026)* — **Publishing Options**: Chose GitHub Pages, initialized repo (`0a743b1`); originated **PWA** idea (`IDEA-01`).
- **`a8a47baf-d1ec-4548-86fb-67eaecccaa99`** *(Mar 28, 2026)* — **Adding Google Analytics**: Added `gtag.js` (`7180c38`); left `G-XXXXXXXXXX` placeholder in script src (`BUG-01`).
- **`2a306b61-fcde-40e5-92c3-954959ef301b`** *(Mar 29, 2026)* — **Enhancing Portfolio Analyzer Dashboard**: Major UI overhaul shipped in `497905f`; left unused `.tranche-card*` CSS (`TASK-02`).
- **`be70375d-60ed-4399-8e6d-43e31e207e8a`** *(Mar 31 – Apr 6, 2026)* — **Fixing Single Account Summary**: Designed Global Settings Bar + Real Returns + Taxes Tab; core implemented & merged into `main` (`83d9c65`), remaining ideas logged as `IDEA-03`.

### Current Consolidation Session
- **`121005cb-dfe5-4755-b31d-2cfde328f85c`** *(Dec 13–14, 2026)* — Audited full repo & all 8 past sessions; split & parked `feat/google-drive-sync`; fixed, verified, merged, and pushed Global Parameters + Taxes (`83d9c65`); created `TASKS.md` and updated `IDEAS.md`.
