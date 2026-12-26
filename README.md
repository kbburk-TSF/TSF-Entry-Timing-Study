# TSF Entry Timing Study

Kevin B. Burk · TSF Research · ORCID 0009-0005-5343-7913

Does buying at a date and limit price specified by Temporal Structural Forecasting (TSF) improve expected return per trade compared with buying the same stocks at random?

This repository documents the December 26, 2026 analysis. The study starts with recorded TSF entries. It evaluates their performance without requiring the proprietary forecast engine.

## Study design

The sample covers 945 securities, including SUNE. Entries run from January 4, 2021 through August 20, 2026. Price records extend through December 23, 2026. The study retained 1,208,141 distinct trades at each of three profit targets, for 3,624,423 trade outcomes. The targets share entries. The 1,785 excluded records lacked a price on or after the 120th calendar day following entry.

Each random run matches the number of trades per stock and target. A common calendar shuffled in blocks of 83 trading days preserves clusters of entries across stocks. The primary comparison draws an entry price from 20 equally spaced prices between the daily low and high. Two further comparisons use the open and close. All methods apply the same profit target, forced close rule and trading costs of 0.1% per side. EV is the mean net return across trades, including forced closes. It measures individual trades, not a compounded portfolio return.

## Reproduce the primary results from the workbooks

Open the **Runs** sheet in each of the ten workbooks. Each contains 9,999 runs. Columns B, E and H hold random price EV for the 5%, 7% and 10% targets. Compare each value with the corresponding unrounded TSF EV in **Results** cells D8, D11 and D14. Pool the counts across seeds before calculating the one-sided p-value. If b runs match or exceed TSF, p = (b + 1) / 99,991. The same historical TSF sample is used throughout.

| Target | TSF EV | Mean random EV | Relative improvement | Runs matching or exceeding TSF | Pooled p |
|---|---:|---:|---:|---:|---:|
| 5% | 1.8265% | 1.3092% | 39.51% | 3 | 0.00004 |
| 7% | 2.2795% | 1.7088% | 33.40% | 23 | 0.00024 |
| 10% | 2.8113% | 2.1903% | 28.35% | 203 | 0.00204 |

Use full precision for comparisons. The **Checks** sheet records the input hashes, run settings and data checks. The **Method** sheet describes the simulation. The remaining sheets report trade outcomes and comparisons by group, stock and year. Annual comparisons are descriptive.

## File layout

The repository root holds the following inputs and scripts. Keep the inputs in the same directory as the local study script.

| File | Purpose |
|---|---|
| `daily_prices.parquet` | Daily security prices |
| `stock_sectors.parquet` | Sector classifications |
| `tsf_distinct_trades.parquet` | Recorded TSF trade inputs |
| `tsf_significance_study_v10.py` | Local study implementation |
| `tsf_study_validation_v3.py` | Study validation program |

The original output directory is named `12-25-27 RUN`. Its files use the December 26, 2026 timestamps recorded in the workbooks. Each seed from 1 through 10 has four outputs with a common run identifier.

| Filename pattern | Contents |
|---|---|
| `tsf_significance_results_*.xlsx` | Workbook with summary tables and run values |
| `random_runs_2026-*.parquet` | Run measures for all entry methods and targets |
| `random_runs_groups_*.parquet` | Run measures for the reported groups |
| `tsf_significance_log_*.txt` | Execution log |

## Run locally

Use a terminal in the repository root. The following commands use Python 3.11 on macOS. The three Parquet inputs must sit beside the study script. The 40 archived outputs stay in their existing subfolder.

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install numpy==2.4.2 pyarrow XlsxWriter
```

**Always specify `--exclude none` to reproduce the 945 security sample.** The v10 default excludes SUNE. The opening comment in the supplied script refers to an older release. Use the filename and flags below.

```bash
for seed in 1 2 3 4 5 6 7 8 9 10
do
  python tsf_significance_study_v10.py --seed "$seed" --runs 9999 --exclude none || break
done
```

The program writes new timestamped outputs beside the script. Keep these separate from the archived results. To limit parallelism, add `--workers 2` to the study command. Verify 945 securities, 3,624,423 retained trade outcomes, and no excluded tickers on the Checks sheet.

## Validate with simulated data

```bash
python tsf_study_validation_v3.py --datasets 1000 --runs 199
```

The validator generates synthetic data. It checks exit calculations and estimates the frequency of significant results under a null model. The dated text report appears beside the script. The validation rates have sampling variation. The per-day EV test gives the same ordering as EV per 30 days because the latter multiplies both sides by 30.

Version 3 updates the v2 import to use the included v10 study module and corrects the script names in the usage notes. The validation calculations are unchanged.

## Computation and verification

The recorded runs used Python 3.11 and NumPy 2.4.2 on Modal. The original command in each workbook identifies the distributed execution wrapper. The repository omits that wrapper and retains the local Python implementation. The study settings were seeds 1 through 10, 9,999 runs per seed, and no excluded tickers. Independent implementations can compare estimates with the table above. Exact run sequences depend on random number generation and how work is distributed.
