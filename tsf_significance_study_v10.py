#!/usr/bin/env python3
"""
tsf_significance_study_v8.py

The study on one computer, with no Modal. It gives the same results as
tsf_significance_study_modal_v2.py with the same seed, runs, exclusions, input
files, and NumPy version. Every run draws from the seed and its own run number.

Compares TSF distinct trades with the same trades opened on random dates.

Tested against random entry (p-values):
  EV per trade, target rate, and EV per 30 days held.
Reported for TSF and random entry (no p-values):
  days held, average return of trades that reached the target, average return
  of forced closes, share of trades that lost 20% or more, worst TSF trade,
  results by entry year, and stock coverage.

New in v8 (the same as modal_v2):
  --exclude drops tickers from TSF and random trades (default SUNE, whose prices
  are wrong). EV per day held is reported per 30 days held. Trade outcomes shows
  whether TSF is better or worse than random entry, with p-values in both
  directions. The median and the TSF-only return distribution are removed. The
  exit check shows four decimals. By year explains its baseline.

New in v6: days held, EV per day held, winner and forced-close returns, large
losses, results by entry year, sample period, and stock coverage.

Reads (same folder as this script):
  tsf_distinct_trades.parquet
  daily_prices.parquet

Writes three new files each time, named with the date and time the study
started and the random seed, so nothing is ever overwritten:
  tsf_significance_results_<timestamp>_seed<seed>.xlsx   results and every run
  random_runs_<timestamp>_seed<seed>.parquet             every run, for scripts
  tsf_significance_log_<timestamp>_seed<seed>.txt        everything printed
The timestamp and seed form the run ID inside all three files.

The seed sets the random dates and random prices. The same seed, number of runs,
script, and input files reproduce the same random runs. A different seed
produces a different set. TSF's own results do not depend on the seed.

EV is net of trading costs: 0.1% on each buy and 0.1% on each sell, the same
formula TSF signal validation uses for net_return.

Nine tests: 5%, 7%, and 10% profit targets, each compared with random trades
entered at a random price, the open, and the close.

Requires: numpy, pyarrow, xlsxwriter
Usage:    caffeinate -i python3 tsf_significance_study_v8.py --seed 1 --runs 9999
Options:  --runs 9999   --seed 20261224   --workers <CPU cores>   --exclude SUNE
"""

import argparse
import hashlib
import json
import os
import shutil
import sys
import tempfile
import time
import traceback
from concurrent.futures import ProcessPoolExecutor
from datetime import date, datetime
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

VERSION = "v10"
MAX_DAYS = 120          # calendar days to the forced close
PRICE_STEPS = 20        # equally likely prices between the day's low and high
ALPHA = 0.05
TRANSACTION_COST_PCT = 0.001    # each buy and each sell
BIG_LOSS = -0.20                # a large loss, after trading costs
BIG_LOSS_GROSS = (1.0 + BIG_LOSS) / (1.0 - TRANSACTION_COST_PCT) ** 2 - 1.0
STOPPED_GAP_DAYS = 10           # price history ending this many days early counts as stopped
CAP = 0.50                      # returns after costs limited to -50% and +50% for the capped EV
CAP_LO_GROSS = (1.0 - CAP) / (1.0 - TRANSACTION_COST_PCT) ** 2 - 1.0
CAP_HI_GROSS = (1.0 + CAP) / (1.0 - TRANSACTION_COST_PCT) ** 2 - 1.0
PRICE_BANDS = [0.0, 5.0, 10.0, 50.0]  # entry price bands: under $5, $5 to $10, $10 to $50, $50 and over
PRICE_LABELS = ["Under $5", "$5 to $10", "$10 to $50", "$50 and over"]
TARGETS = [0.05, 0.07, 0.10]
MODES = ["random_price", "open", "close"]
MODE_LABELS = {"random_price": "Random price", "open": "Open", "close": "Close"}

HERE = Path(__file__).resolve().parent
TRADES_FILE = HERE / "tsf_distinct_trades.parquet"
PRICES_FILE = HERE / "daily_prices.parquet"
SECTORS_FILE = HERE / "stock_sectors.parquet"
GROUPS_FILE = None                          # set when the study starts
XLSX_FILE = RUNS_FILE = LOG_FILE = None     # set when the study starts
RUN_ID = COMMAND = ""

T32 = np.array(TARGETS, dtype=np.float32)

# Measures calculated in every run, in this order. Tested measures get p-values.
MEASURES = ["ev", "hit", "epd", "days", "win", "loss", "big", "evcap"]
TESTED = ["ev", "hit", "epd", "evcap"]
MEASURE_LABELS = {
    "ev": "EV after costs", "hit": "Reached target", "epd": "EV per 30 days held",
    "days": "Days held", "win": "Average return of trades that reached the target",
    "loss": "Average return of forced closes", "big": f"Trades that lost {-BIG_LOSS:.0%} or more",
    "evcap": f"EV with returns capped at -{CAP:.0%} and +{CAP:.0%}",
}
GROUPINGS = ["sector", "price", "trading"]
GROUPING_LABELS = {"sector": "Sector", "price": "Entry price",
                   "trading": "Stocks still trading and stocks that stopped"}



# =============================================================================
# TIMESTAMPED OUTPUTS
# =============================================================================

def name_outputs(seed, runs, exclude):
    """Name this run's files by start time and seed. Never reuse an existing name."""
    global XLSX_FILE, RUNS_FILE, LOG_FILE, RUN_ID, COMMAND, GROUPS_FILE
    COMMAND = (f"python3 tsf_significance_study_{VERSION}.py --seed {seed} --runs {runs} "
               f"--exclude {','.join(exclude) or 'none'}")
    while True:
        RUN_ID = datetime.now().strftime("%Y-%m-%d_%H%M%S") + f"_seed{seed}"
        XLSX_FILE = HERE / f"tsf_significance_results_{RUN_ID}.xlsx"
        RUNS_FILE = HERE / f"random_runs_{RUN_ID}.parquet"
        LOG_FILE = HERE / f"tsf_significance_log_{RUN_ID}.txt"
        GROUPS_FILE = HERE / f"random_runs_groups_{RUN_ID}.parquet"
        if not (XLSX_FILE.exists() or RUNS_FILE.exists() or GROUPS_FILE.exists()):
            try:
                LOG_FILE.touch(exist_ok=False)
                return
            except FileExistsError:
                pass
        time.sleep(1)


QUIET = False       # set inside Modal containers


def say(message=""):
    """Print with the time, and save the same lines to this run's log."""
    if QUIET:
        return
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    lines = [f"[{now}] {x}" if x.strip() else "" for x in str(message).split("\n")]
    print("\n".join(lines), flush=True)
    if LOG_FILE:
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")


# =============================================================================
# EXITS (one function for TSF and random trades)
# =============================================================================

def simulate(o, h, c, first, last, price, target):
    """Exit each trade at the first day from `first` through `last` whose high
    reaches the target. The exit price is the target, or the open if the stock
    opened above the target. A trade that never reaches the target closes at
    the closing price on `last`. Returns (exit index, exit price, hit)."""
    goal = price * (1.0 + target)
    exit_idx = last.copy()
    exit_price = c[last].copy()
    hit = np.zeros(len(price), dtype=bool)
    active = np.arange(len(price))
    pos = first.copy()
    while active.size:
        p = pos[active]
        reached = h[p] >= goal[active]
        done = active[reached]
        if done.size:
            day = pos[done]
            exit_idx[done] = day
            exit_price[done] = np.maximum(o[day], goal[done])
            hit[done] = True
        active = active[~reached]
        active = active[pos[active] < last[active]]
        pos[active] += 1
    return exit_idx, exit_price, hit


# =============================================================================
# INPUT
# =============================================================================

def after_costs(ev):
    """Every trade pays the same cost, so average return converts directly."""
    return (1.0 - TRANSACTION_COST_PCT) ** 2 * (1.0 + ev) - 1.0


def to_days(col):
    return col.cast(pa.int32()).to_numpy()


def load(exclude=()):
    """Read both files. Tickers in exclude are dropped from the trades and the prices."""
    for f in (TRADES_FILE, PRICES_FILE):
        if not f.exists():
            sys.exit(f"{f.name} is missing. Put it in the same folder as this script.")
    trades_meta = {k.decode(): v.decode() for k, v in
                   (pq.ParquetFile(TRADES_FILE).metadata.metadata or {}).items()
                   if k != b"ARROW:schema"}
    t = pq.read_table(TRADES_FILE).combine_chunks()
    p = pq.read_table(PRICES_FILE).combine_chunks()
    trades_meta["_rows_in_file"] = t.num_rows
    if exclude:
        import pyarrow.compute as pc
        drop = pa.array(sorted(exclude))
        t = t.filter(pc.invert(pc.is_in(t["ticker"], value_set=drop))).combine_chunks()
        p = p.filter(pc.invert(pc.is_in(p["ticker"], value_set=drop))).combine_chunks()
    trades_meta["_rows_excluded"] = trades_meta["_rows_in_file"] - t.num_rows
    sectors = {}
    if SECTORS_FILE.exists():
        st = pq.read_table(SECTORS_FILE)
        sectors = dict(zip(st["ticker"].to_pylist(), st["sector"].to_pylist()))
    trades_meta["_sectors"] = sectors

    trades = {k: t[k].to_numpy() for k in
              ("ticker", "entry_price", "profit_target", "exit_price", "gross_return")}
    trades["entry"] = to_days(t["entry_date"].combine_chunks())
    trades["exit"] = to_days(t["exit_date"].combine_chunks())
    prices = {k: p[k].to_numpy() for k in ("ticker", "open", "high", "low", "close")}
    prices["day"] = to_days(p["date"].combine_chunks())
    return trades, prices, trades_meta


def prepare(trades, prices, meta, work):
    epoch = date(1970, 1, 1).toordinal()
    start = date.fromisoformat(meta.get("entry_start_date", "2021-01-01")).toordinal() - epoch
    cutoff = date.fromisoformat(meta.get("entry_cutoff_date", "2026-08-20")).toordinal() - epoch

    # Rows with a missing or zero price cannot be traded on.
    ok = np.ones(len(prices["day"]), dtype=bool)
    for k in ("open", "high", "low", "close"):
        v = prices[k].astype(np.float64)
        ok &= np.isfinite(v) & (v > 0)
    bad_rows = int((~ok).sum())
    prices = {k: v[ok] for k, v in prices.items()}

    tickers = np.unique(trades["ticker"].astype(str))
    n_s = len(tickers)
    p_tick = prices["ticker"].astype(str)
    in_window = (prices["day"] >= start) & (prices["day"] <= cutoff)
    calendar = np.unique(prices["day"][in_window])
    n_d = len(calendar)

    order = np.lexsort((prices["day"], p_tick))
    p_tick = p_tick[order]
    prices = {k: v[order] for k, v in prices.items() if k != "ticker"}
    lo_i = np.searchsorted(p_tick, tickers, "left")
    hi_i = np.searchsorted(p_tick, tickers, "right")

    t_stock = np.searchsorted(tickers, trades["ticker"].astype(str))
    t_order = np.argsort(t_stock, kind="stable")
    trades = {k: v[t_order] for k, v in trades.items() if k != "ticker"}
    t_stock = t_stock[t_order]
    t_lo = np.searchsorted(t_stock, np.arange(n_s), "left")
    t_hi = np.searchsorted(t_stock, np.arange(n_s), "right")
    n_t = len(t_stock)

    # Returns for every possible random entry. A return at or above the target
    # always means the trade reached the target, so one table holds both facts.
    fixed = np.lib.format.open_memmap(work / "fixed.npy", "w+", np.float32, (n_s * n_d, 2, 3))
    fixed[:] = np.nan
    rand = [np.lib.format.open_memmap(work / f"rand{i}.npy", "w+", np.float32,
                                      (n_s * n_d * PRICE_STEPS,)) for i in range(3)]
    # Calendar days from entry to exit, for the same entries.
    fixed_days = np.lib.format.open_memmap(work / "fixed_days.npy", "w+", np.int16, (n_s * n_d, 2, 3))
    rand_days = [np.lib.format.open_memmap(work / f"rand_days{i}.npy", "w+", np.int16,
                                           (n_s * n_d * PRICE_STEPS,)) for i in range(3)]
    # Random price entry on every eligible day, summed by stock and year: the
    # same-stock, same-year baseline for the results by entry year.
    cal_year = calendar.astype("datetime64[D]").astype("datetime64[Y]").astype(int) + 1970
    years = np.unique(cal_year)
    n_y = len(years)
    yr_ev = np.zeros((n_s, n_y, 3))
    yr_hit = np.zeros((n_s, n_y, 3))
    yr_n = np.zeros((n_s, n_y))
    last_price_day = int(prices["day"].max())
    stopped = np.zeros(n_s, dtype=bool)
    started_late = np.zeros(n_s, dtype=bool)
    eligible = np.zeros((n_s, n_d), dtype=bool)
    usable = np.zeros(n_t, dtype=bool)
    exit_match = np.zeros(n_t, dtype=bool)
    fractions = (np.arange(PRICE_STEPS) + 0.5) / PRICE_STEPS

    began = time.time()
    for s in range(n_s):
        a, b = lo_i[s], hi_i[s]
        day = prices["day"][a:b]
        h, l, c = (prices[k][a:b].astype(np.float64) for k in ("high", "low", "close"))
        o = np.clip(prices["open"][a:b].astype(np.float64), l, h)
        n = len(day)
        if n:
            stopped[s] = day[-1] < last_price_day - STOPPED_GAP_DAYS
            started_late[s] = day[0] > start + STOPPED_GAP_DAYS

        # TSF trades: recalculate the exits and compare them with the record.
        x, y = t_lo[s], t_hi[s]
        entry = trades["entry"][x:y]
        last = np.searchsorted(day, entry + MAX_DAYS, "left")
        first = np.searchsorted(day, entry, "right")
        good = (last < n) & np.isin(entry, calendar) & (entry >= start) & (entry <= cutoff)
        usable[x:y] = good
        g = np.flatnonzero(good)
        if g.size:
            ei, ep, _ = simulate(o, h, c, first[g], last[g],
                                 trades["entry_price"][x:y][g], trades["profit_target"][x:y][g])
            same_day = day[ei] == trades["exit"][x:y][g]
            recorded = trades["exit_price"][x:y][g]
            exit_match[x + g] = same_day & (np.abs(ep - recorded) <= np.maximum(0.01, 1e-4 * recorded))

        # Random trades: every day with a full 120 days of prices after it.
        i = np.flatnonzero((day >= start) & (day <= cutoff))
        last = np.searchsorted(day, day[i] + MAX_DAYS, "left")
        i, last = i[last < n], last[last < n]
        if not i.size:
            continue
        cal = np.searchsorted(calendar, day[i])
        eligible[s, cal] = True
        entry_px = np.concatenate([
            l[i][:, None] + (h[i] - l[i])[:, None] * fractions[None, :],
            o[i][:, None], c[i][:, None]], axis=1)
        width = PRICE_STEPS + 2
        px = np.repeat(entry_px.ravel(), 3)
        tg = np.tile(np.array(TARGETS), len(i) * width)
        fi = np.repeat(i + 1, width * 3)
        la = np.repeat(last, width * 3)
        xi, ep, hit = simulate(o, h, c, fi, la, px, tg)
        held = (day[xi] - np.repeat(day[i], width * 3)).astype(np.int16).reshape(len(i), width, 3)
        r = (ep / px - 1.0).astype(np.float32)
        t32 = np.tile(T32, len(i) * width)
        r = np.where(hit, np.maximum(r, t32), np.minimum(r, np.nextafter(t32, np.float32(-1))))
        r = r.reshape(len(i), width, 3)
        cell = s * n_d + cal
        fixed[cell] = r[:, PRICE_STEPS:, :]
        fixed_days[cell] = held[:, PRICE_STEPS:, :]
        block = (cell[:, None] * PRICE_STEPS + np.arange(PRICE_STEPS)).ravel()
        for k in range(3):
            rand[k][block] = r[:, :PRICE_STEPS, k].ravel()
            rand_days[k][block] = held[:, :PRICE_STEPS, k].ravel()
        yi = np.searchsorted(years, cal_year[cal])
        rp = r[:, :PRICE_STEPS, :].astype(np.float64)
        np.add.at(yr_ev[s], yi, rp.mean(axis=1))
        np.add.at(yr_hit[s], yi, (rp >= T32).mean(axis=1))
        np.add.at(yr_n[s], yi, 1)
        if (s + 1) % 100 == 0 or s + 1 == n_s:
            say(f"  {s + 1}/{n_s} stocks prepared, {time.time() - began:.0f}s")

    # TSF results come from the recorded trades.
    tsf, groups = [], []
    t_cal = np.searchsorted(calendar, trades["entry"])
    key_all = t_stock.astype(np.int64) * n_d + np.minimum(t_cal, n_d - 1)
    cells = np.unique(key_all[usable])
    counts = np.zeros((len(cells), 3), dtype=np.int64)
    for k, target in enumerate(TARGETS):
        m = usable & np.isclose(trades["profit_target"], target)
        if not m.any():
            sys.exit(f"No TSF trades were found at the {target:.0%} target.")
        ret = trades["gross_return"][m]
        won = ret >= target - 1e-9
        held = (trades["exit"][m] - trades["entry"][m]).astype(np.float64)
        tsf.append({"trades": int(m.sum()), "ev": float(ret.mean()), "hit": float(won.mean()),
                    "days": float(held.mean()), "days_median": float(np.median(held)),
                    "win": float(ret[won].mean()) if won.any() else float("nan"),
                    "loss": float(ret[~won].mean()) if (~won).any() else float("nan"),
                    "big": float((ret < BIG_LOSS_GROSS).mean()),
                    "worst": float(ret.min()), "p01": float(np.percentile(ret, 1)),
                    "p05": float(np.percentile(ret, 5)),
                    "evcap": float(np.clip(ret, CAP_LO_GROSS, CAP_HI_GROSS).mean())})
        counts[:, k] = np.bincount(np.searchsorted(cells, key_all[m]), minlength=len(cells))

    # Groups of cells: sector of the stock, entry price band of the cell, and
    # whether the stock kept trading.
    cell_stock, cell_day = cells // n_d, cells % n_d
    t_cell = np.searchsorted(cells, key_all)
    sector_map = meta.get("_sectors", {})
    stock_sector = np.array([sector_map.get(str(x), "Unknown") or "Unknown" for x in tickers])
    sector_names = sorted(set(stock_sector[np.unique(cell_stock)]))
    px_sum = np.bincount(t_cell[usable], weights=trades["entry_price"][usable], minlength=len(cells))
    px_n = np.bincount(t_cell[usable], minlength=len(cells))
    cell_price = px_sum / np.maximum(px_n, 1)
    cell_groups = {
        "sector": np.searchsorted(sector_names, stock_sector[cell_stock]),
        "price": np.searchsorted(PRICE_BANDS, cell_price, side="right") - 1,
        "trading": stopped[cell_stock].astype(np.int64),
    }
    group_names = {"sector": sector_names, "price": PRICE_LABELS,
                   "trading": ["Still trading", "Stopped trading"]}
    tsf_groups = {}
    for g, cg in cell_groups.items():
        ng = len(group_names[g])
        rows = []
        for k, target in enumerate(TARGETS):
            m = usable & np.isclose(trades["profit_target"], target)
            gid = cg[t_cell[m]]
            ret = trades["gross_return"][m]
            n = np.bincount(gid, minlength=ng).astype(np.float64)
            rows.append({"trades": n.tolist(),
                         "ev": (np.bincount(gid, weights=ret, minlength=ng) / np.maximum(n, 1)).tolist(),
                         "hit": (np.bincount(gid, weights=(ret >= target - 1e-9), minlength=ng)
                                 / np.maximum(n, 1)).tolist()})
        tsf_groups[g] = rows

    # TSF EV of each stock, for the comparison by stock.
    tsf_stock = []
    for k, target in enumerate(TARGETS):
        m = usable & np.isclose(trades["profit_target"], target)
        n = np.bincount(t_stock[m], minlength=n_s).astype(np.float64)
        tsf_stock.append({"trades": n.tolist(),
                          "ev": (np.bincount(t_stock[m], weights=trades["gross_return"][m], minlength=n_s)
                                 / np.maximum(n, 1)).tolist()})

    # Each stock's eligible days, used when a shuffled date has no prices.
    el_count = eligible.sum(axis=1)
    el_start = np.concatenate([[0], np.cumsum(el_count)[:-1]])
    el_days = np.nonzero(eligible)[1]

    # Results by entry year: TSF against random price entry in the same stocks
    # and the same year, weighted by TSF's number of trades in each stock.
    t_year = trades["entry"].astype("datetime64[D]").astype("datetime64[Y]").astype(int) + 1970
    by_year = []
    for k, target in enumerate(TARGETS):
        m = usable & np.isclose(trades["profit_target"], target)
        for y_i, y in enumerate(years):
            my = m & (t_year == y)
            if not my.any():
                continue
            ret = trades["gross_return"][my]
            w = np.bincount(t_stock[my], minlength=n_s).astype(np.float64)
            ok_s = yr_n[:, y_i] > 0
            w = w * ok_s
            base_ev = float((w * yr_ev[:, y_i, k] / np.maximum(yr_n[:, y_i], 1)).sum() / w.sum())
            base_hit = float((w * yr_hit[:, y_i, k] / np.maximum(yr_n[:, y_i], 1)).sum() / w.sum())
            by_year.append({"target": target, "year": int(y), "trades": int(my.sum()),
                            "tsf_ev": float(ret.mean()), "base_ev": base_ev,
                            "tsf_hit": float((ret >= target - 1e-9).mean()), "base_hit": base_hit})

    # Stocks whose prices stop or start inside the window.
    traded = np.zeros(n_s, dtype=bool)
    traded[np.unique(t_stock[usable])] = True

    for f in [fixed, fixed_days, *rand, *rand_days]:
        f.flush()
    span = int(calendar[-1] - calendar[0]) + 1
    np.savez(work / "setup.npz", stock=cells // n_d, day=cells % n_d, counts=counts,
             eligible=eligible, el_count=el_count, el_start=el_start, el_days=el_days,
             n_d=n_d, block=max(1, round(MAX_DAYS * n_d / span)), n_s=n_s,
             g_sector=cell_groups["sector"], g_price=cell_groups["price"], g_trading=cell_groups["trading"],
             ng_sector=len(sector_names), ng_price=len(PRICE_LABELS), ng_trading=2,
)
    tsf_days = trades["entry"][usable]
    info = {
        "stocks": n_s, "calendar_days": n_d, "by_year": by_year,
        "tickers": [str(x) for x in tickers], "stock_sector": stock_sector.tolist(),
        "group_names": group_names, "tsf_groups": tsf_groups, "tsf_stock": tsf_stock,
        "sectors_file": SECTORS_FILE.name if sector_map else "not found",
        "tsf_first_entry": date.fromordinal(int(tsf_days.min()) + epoch),
        "tsf_last_entry": date.fromordinal(int(tsf_days.max()) + epoch),
        "last_price_day": date.fromordinal(last_price_day + epoch),
        "stocks_in_price_file": int(len(np.unique(p_tick))),
        "stocks_stopped": int((stopped & traded).sum()),
        "stocks_started_late": int((started_late & traded).sum()),
        "trades_in_stopped": int(np.isin(t_stock[usable], np.flatnonzero(stopped)).sum()),
        "first_day": date.fromordinal(int(calendar[0]) + epoch),
        "last_day": date.fromordinal(int(calendar[-1]) + epoch),
        "trades_in_file": int(meta.get("_rows_in_file", n_t)), "trades_excluded": int(meta.get("_rows_excluded", 0)),
        "trades_after_exclusion": n_t, "trades_used": int(usable.sum()),
        "exit_matches": int(exit_match.sum()), "bad_price_rows": bad_rows,
        "block": max(1, round(MAX_DAYS * n_d / span)),
    }
    return tsf, info


# =============================================================================
# RANDOM RUNS
# =============================================================================

W = {}


def init_worker(work, seed):
    work = Path(work)
    z = np.load(work / "setup.npz")
    W.update({k: z[k] for k in z.files})
    W["n_d"], W["block"] = int(W["n_d"]), int(W["block"])
    W["fixed"] = np.load(work / "fixed.npy", mmap_mode="r")
    W["rand"] = [np.load(work / f"rand{i}.npy", mmap_mode="r") for i in range(3)]
    W["fixed_days"] = np.load(work / "fixed_days.npy", mmap_mode="r")
    W["rand_days"] = [np.load(work / f"rand_days{i}.npy", mmap_mode="r") for i in range(3)]
    W["totals"] = W["counts"].sum(axis=0).astype(np.float64)
    W["seed"] = seed
    W["n_s"] = int(W["n_s"])
    ncell = len(W["stock"])
    W["tcell"] = [np.repeat(np.arange(ncell), W["counts"][:, k]) for k in range(3)]
    W["tstock"] = [W["stock"][W["tcell"][k]] for k in range(3)]
    W["tg"] = {g: [W[f"g_{g}"][W["tcell"][k]] for k in range(3)] for g in GROUPINGS}
    W["ng"] = {g: int(W[f"ng_{g}"]) for g in GROUPINGS}


def shuffled_calendar(rng, n_d, block):
    """Start the calendar at a random day, cut it into blocks, and shuffle them."""
    days = np.roll(np.arange(n_d), -int(rng.integers(n_d)))
    parts = [days[i:i + block] for i in range(0, n_d, block)]
    return np.concatenate([parts[i] for i in rng.permutation(len(parts))])


def one_run(run):
    """Returns EV and target rate for [mode][target], plus the redrawn share."""
    rng = np.random.default_rng([W["seed"], run])
    stock, counts, n_d = W["stock"], W["counts"], W["n_d"]
    new_day = shuffled_calendar(rng, n_d, W["block"])[W["day"]]
    missing = np.flatnonzero(~W["eligible"][stock, new_day])
    if missing.size:
        s = stock[missing]
        pick = (rng.random(missing.size) * W["el_count"][s]).astype(np.int64)
        new_day[missing] = W["el_days"][W["el_start"][s] + pick]
    cell = stock * n_d + new_day

    out = np.full((len(MEASURES), 3, 3), np.nan)            # measure x mode x target
    tot = W["totals"]

    def fill(m, k, r, d, n):
        """r returns, d days held, n trade counts (weights) for one mode and target."""
        won = r >= T32[k]
        out[0, m, k] = (r * n).sum() / tot[k]
        out[1, m, k] = (won * n).sum() / tot[k]
        out[3, m, k] = (d * n).sum() / tot[k]
        nw = (won * n).sum()
        out[4, m, k] = (r * won * n).sum() / nw if nw else np.nan
        nl = tot[k] - nw
        out[5, m, k] = (r * ~won * n).sum() / nl if nl else np.nan
        out[6, m, k] = ((r < BIG_LOSS_GROSS) * n).sum() / tot[k]
        out[7, m, k] = (np.clip(r, CAP_LO_GROSS, CAP_HI_GROSS) * n).sum() / tot[k]

    r = W["fixed"][cell].astype(np.float64)                 # cells x (open, close) x target
    d = W["fixed_days"][cell].astype(np.float64)
    for m in range(2):
        for k in range(3):
            fill(m + 1, k, r[:, m, k], d[:, m, k], counts[:, k])
    base = cell * PRICE_STEPS
    groups = {g: np.zeros((2, W["ng"][g], 3)) for g in GROUPINGS}   # sums of returns, of hits
    stock_sum = np.zeros((W["n_s"], 3))
    for k in range(3):                                      # one price draw per trade
        idx = np.repeat(base, counts[:, k])
        idx += rng.integers(0, PRICE_STEPS, size=len(idx), dtype=np.uint8)
        v = W["rand"][k][idx].astype(np.float64)
        fill(0, k, v, W["rand_days"][k][idx].astype(np.float64), np.ones(len(idx)))
        won = (v >= T32[k]).astype(np.float64)
        for g in GROUPINGS:
            groups[g][0, :, k] = np.bincount(W["tg"][g][k], weights=v, minlength=W["ng"][g])
            groups[g][1, :, k] = np.bincount(W["tg"][g][k], weights=won, minlength=W["ng"][g])
        stock_sum[:, k] = np.bincount(W["tstock"][k], weights=v, minlength=W["n_s"])
    redrawn = counts[missing].sum() / W["totals"].sum()
    return run, out, redrawn, groups, stock_sum


def run_all(work, seed, runs, workers):
    res = np.empty((runs, len(MEASURES), 3, 3))
    redrawn = np.empty(runs)
    gres, stock_sum = None, None
    began, done = time.time(), 0
    step = max(1, runs // 20)
    with ProcessPoolExecutor(workers, initializer=init_worker, initargs=(str(work), seed)) as pool:
        for run, o, r, g, ss in pool.map(one_run, range(1, runs + 1), chunksize=8):
            res[run - 1], redrawn[run - 1] = o, r
            if gres is None:
                gres = {k: np.empty((runs,) + v.shape) for k, v in g.items()}
                stock_sum = np.zeros_like(ss)
            for k, v in g.items():
                gres[k][run - 1] = v
            stock_sum += ss
            done += 1
            if done % step == 0 or done == runs:
                spent = time.time() - began
                say(f"  {done:,}/{runs:,} runs, {spent / 60:.1f} min, "
                      f"about {spent / done * (runs - done) / 60:.1f} min left")
    return res, float(redrawn.mean()), gres, stock_sum / runs


# =============================================================================
# OUTPUT
# =============================================================================

def sha256(path):
    d = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            d.update(chunk)
    return d.hexdigest()


def build_extra(tsf, info, gres, stock_mean):
    """Per-run results for groups and stocks, after trading costs."""
    extra = {"groups": {}, "stocks": []}
    for g in GROUPINGS:
        rows = []
        for i in range(len(info["group_names"][g])):
            per_k = []
            for k in range(3):
                t = info["tsf_groups"][g][k]
                n = t["trades"][i]
                per_k.append({"trades": int(n),
                              "ev": (after_costs(t["ev"][i]), after_costs(gres[g][:, 0, i, k] / max(n, 1))),
                              "hit": (t["hit"][i], gres[g][:, 1, i, k] / max(n, 1))})
            rows.append(per_k)
        extra["groups"][g] = rows
    contrib_total = np.zeros(len(info["tickers"]))
    for k in range(3):
        t = info["tsf_stock"][k]
        n = np.array(t["trades"])
        tsf_ev = after_costs(np.array(t["ev"]))
        rand_ev = after_costs(stock_mean[:, k] / np.maximum(n, 1))
        has = n > 0
        contrib = np.where(has, n * (tsf_ev - rand_ev), 0.0)
        contrib_total += contrib
        total = contrib.sum()
        top = np.sort(contrib)[::-1]
        extra["stocks"].append({"n": int(has.sum()), "ahead": int((has & (tsf_ev > rand_ev)).sum()),
                                "top10": float(top[:10].sum() / total) if total else 0.0,
                                "top50": float(top[:50].sum() / total) if total else 0.0,
                                "trades": n.astype(int).tolist(), "tsf": tsf_ev.tolist(), "rand": rand_ev.tolist()})
    has_any = np.array(info["tsf_stock"][0]["trades"]) > 0
    extra["stock_order"] = [int(i) for i in np.argsort(-contrib_total) if has_any[i]]
    return extra


def write_group_runs(gres, info, seed):
    """Every run's results by group, random price entry, before trading costs."""
    rows = {"kind": [], "name": [], "profit_target": [], "run": [], "sum_returns_or_ev": [],
            "sum_hits_or_rate": [], "avg_days": []}
    runs = len(next(iter(gres.values())))
    run_ids = np.arange(1, runs + 1)
    for g in GROUPINGS:
        for i, gname in enumerate(info["group_names"][g]):
            for k, t in enumerate(TARGETS):
                rows["kind"] += [g] * runs
                rows["name"] += [gname] * runs
                rows["profit_target"] += [t] * runs
                rows["run"].append(run_ids)
                rows["sum_returns_or_ev"].append(gres[g][:, 0, i, k])
                rows["sum_hits_or_rate"].append(gres[g][:, 1, i, k])
                rows["avg_days"].append(np.full(runs, np.nan))
    tb = pa.table({"kind": rows["kind"], "name": rows["name"], "profit_target": rows["profit_target"],
                   "run": pa.array(np.concatenate(rows["run"]), pa.int32()),
                   "sum_returns_or_ev": np.concatenate(rows["sum_returns_or_ev"]),
                   "sum_hits_or_rate": np.concatenate(rows["sum_hits_or_rate"]),
                   "avg_days": np.concatenate(rows["avg_days"])})
    tb = tb.replace_schema_metadata({
        "study_script": f"tsf_significance_study_{VERSION}.py", "seed": str(seed), "run_id": RUN_ID,
        "command": COMMAND, "basis": "random price entry, before trading costs",
        "groups": "sum_returns_or_ev and sum_hits_or_rate are sums over the group's random trades"})
    pq.write_table(tb, GROUPS_FILE, compression="zstd")


def write_runs(res, seed, tsf):
    runs = len(res)
    cols = {"entry_mode": [], "profit_target": [], "run": []}
    for name in MEASURES:
        cols[name] = []
    for m, mode in enumerate(MODES):
        for k, t in enumerate(TARGETS):
            cols["entry_mode"] += [mode] * runs
            cols["profit_target"] += [t] * runs
            cols["run"].append(np.arange(1, runs + 1))
            for x, name in enumerate(MEASURES):
                cols[name].append(res[:, x, m, k])
    data = {"entry_mode": cols["entry_mode"], "profit_target": cols["profit_target"],
            "run": pa.array(np.concatenate(cols["run"]), pa.int32())}
    names = {"ev": "random_ev", "hit": "random_target_rate", "epd": "random_ev_per_30_days_held",
             "days": "random_days_held", "win": "random_avg_return_reached_target",
             "loss": "random_avg_return_forced_close", "big": "random_share_big_loss",
             "evcap": "random_ev_capped"}
    for name in MEASURES:
        data[names[name]] = np.concatenate(cols[name])
    tb = pa.table(data)
    tb = tb.replace_schema_metadata({
        "study_script": f"tsf_significance_study_{VERSION}.py", "seed": str(seed), "run_id": RUN_ID,
        "command": COMMAND, "runs": str(runs), "ev_basis": "after trading costs",
        "days_basis": "calendar days from entry to exit",
        "big_loss": f"return after costs below {BIG_LOSS}",
        "transaction_cost_each_side": str(TRANSACTION_COST_PCT), "row_count": str(tb.num_rows),
        "tsf_results": json.dumps({name: [tsf[k][name] for k in range(3)] for name in MEASURES}),
        "tsf_trades": json.dumps([tsf[k]["trades"] for k in range(3)])})
    pq.write_table(tb, RUNS_FILE, compression="zstd")


def p_value(v, obs, higher=True):
    beat = int((v >= obs).sum()) if higher else int((v <= obs).sum())
    return beat, (beat + 1) / (len(v) + 1)


def write_workbook(tsf, res, info, checks, seed, exclude, extra):
    import xlsxwriter
    from xlsxwriter.utility import xl_col_to_name as col

    runs = len(res)
    wb = xlsxwriter.Workbook(str(XLSX_FILE))
    wb.set_calc_mode("auto")
    F = lambda **k: wb.add_format({"font_name": "Arial", "font_size": 10, "valign": "vcenter", **k})
    navy = "#1F3A5F"
    title = F(bold=True, font_size=16, font_color=navy)
    sub = F(font_size=11, font_color="#444444")
    h2 = F(bold=True, font_size=12, font_color=navy)
    head = F(bold=True, font_color="white", bg_color=navy, align="center", text_wrap=True, border=1,
             border_color="#BFC7D1")
    box = dict(border=1, border_color="#D5DAE1")
    text = F(**box)
    integer = F(num_format="#,##0", **box)
    pct = F(num_format="0.00%", **box)
    pct3 = F(num_format="0.000%", **box)
    days_f = F(num_format="0.0", align="center", **box)
    points = F(num_format='+0.00" pts";-0.00" pts";0.00" pts"', **box)
    points3 = F(num_format='+0.000" pts";-0.000" pts";0.000" pts"', **box)
    days_diff = F(num_format='+0.0" days";-0.0" days";0.0" days"', **box)
    relative = F(num_format='+0.0%;-0.0%;0.0%', bold=True, align="center", **box)
    target_f = F(num_format="0%", align="center", bold=True, **box)
    year_f = F(num_format="0", align="center", bold=True, **box)
    p_f = F(num_format="0.0000", bold=True, align="center", **box)
    z_f = F(num_format="0.00", align="center", **box)
    yesno = F(bold=True, align="center", **box)
    good, bad = F(font_color="#0B6B3A", bg_color="#DDF3E4"), F(font_color="#9B1C1C", bg_color="#FBE3E3")
    note = F(text_wrap=True, valign="top")
    alpha_f = F(num_format="0.00", font_color="#0000FF", bg_color="#FFF9D6", align="center", **box)
    value_fmt = {"ev": (pct, points), "hit": (pct, points), "epd": (pct, points), "evcap": (pct, points),
                 "days": (days_f, days_diff), "win": (pct, points), "loss": (pct, points),
                 "big": (pct, points)}

    ws, ot, bg, bs, yr, ch, md, ck, rn = (wb.add_worksheet(n) for n in
        ("Results", "Trade outcomes", "By group", "By stock", "By year", "Charts", "Method", "Checks", "Runs"))
    for w in (ws, ot, bg, bs, yr, ch, md, ck, rn):
        w.hide_gridlines(2)

    # ---- Runs: column A is the run, then nine columns for each measure
    tests = [(k, m) for k in range(3) for m in range(3)]
    rn.write(0, 0, "Run", head)
    plain_int = F(num_format="#,##0")
    plain = {"ev": F(num_format="0.000%"), "hit": F(num_format="0.000%"), "epd": F(num_format="0.000%"), "evcap": F(num_format="0.000%"),
             "days": F(num_format="0.00"), "win": F(num_format="0.000%"), "loss": F(num_format="0.000%"),
             "big": F(num_format="0.000%")}
    rn.write_column(1, 0, range(1, runs + 1), plain_int)
    col0 = {}
    for x, name in enumerate(MEASURES):
        col0[name] = 1 + x * 9
        for j, (k, m) in enumerate(tests):
            label = f"{TARGETS[k]:.0%} target, {MODE_LABELS[MODES[m]].lower()}"
            rn.write(0, col0[name] + j, f"{MEASURE_LABELS[name]}: {label}", head)
            rn.write_column(1, col0[name] + j, res[:, x, m, k], plain[name])
    rn.set_row(0, 60)
    rn.set_column(0, 0, 8)
    rn.set_column(1, 9 * len(MEASURES), 14)
    rn.freeze_panes(1, 1)

    def runs_range(name, j):
        c = col(col0[name] + j)
        return f"Runs!${c}$2:${c}${runs + 1}"

    # ---- Results: the tested measures
    ws.set_column(0, 0, 10)
    ws.set_column(1, 1, 15)
    ws.set_column(2, 12, 13)
    ws.write(0, 0, "TSF statistical significance study", title)
    ws.write(1, 0, f"{info['stocks']:,} stocks, TSF entries {info['tsf_first_entry']:%B %-d, %Y} through "
                   f"{info['tsf_last_entry']:%B %-d, %Y}, prices through {info['last_price_day']:%B %-d, %Y}, "
                   f"{MAX_DAYS}-day forced close, {runs:,} random runs per test, trading costs deducted", sub)
    ws.write(2, 0, f"Random seed: {seed}     Run ID: {RUN_ID}", F(bold=True, font_size=11, font_color=navy))
    ws.write(3, 0, "Significant when p is below", F(bold=True))
    ws.write(3, 3, ALPHA, alpha_f)
    alpha_ref = "$D$4"

    summary = {}
    headings = {"ev": "EV per trade, after trading costs",
                "hit": f"Trades that reached the profit target within {MAX_DAYS} days",
                "epd": "EV per 30 calendar days held, after trading costs (EV per trade / average days held x 30)",
                "evcap": f"EV per trade with every return capped at -{CAP:.0%} and +{CAP:.0%}, after trading costs"}

    def table(top, name):
        x_i = MEASURES.index(name)
        ws.write(top, 0, headings[name], h2)
        heads = ["Profit target", "Random entry", "TSF distinct trades", f"TSF", "Average random",
                 "Edge (percentage points)", "TSF compared with random",
                 "Random range: low (2.5%)", "Random range: high (97.5%)",
                 "Runs that match or beat TSF", "Standard deviations above random", "p-value",
                 "Significant"]
        for c, t in enumerate(heads):
            ws.write(top + 1, c, t, head)
        ws.set_row(top + 1, 45)
        first = top + 2
        vf, df = value_fmt[name]
        for j, (k, m) in enumerate(tests):
            r, x = first + j, first + j + 1
            v = res[:, x_i, m, k]
            obs = tsf[k][name]
            rng = runs_range(name, j)
            beat, p = p_value(v, obs)
            sd = v.std(ddof=1)
            ws.write(r, 0, TARGETS[k], target_f)
            ws.write(r, 1, MODE_LABELS[MODES[m]], text)
            ws.write(r, 2, tsf[k]["trades"], integer)
            ws.write(r, 3, obs, vf)
            ws.write_formula(r, 4, f"=AVERAGE({rng})", vf, v.mean())
            ws.write_formula(r, 5, f"=(D{x}-E{x})*100", df, (obs - v.mean()) * 100)
            ws.write_formula(r, 6, f'=IF(E{x}>0,D{x}/E{x}-1,"n/a")', relative,
                             obs / v.mean() - 1 if v.mean() > 0 else "n/a")
            ws.write_formula(r, 7, f"=PERCENTILE({rng},0.025)", vf, np.percentile(v, 2.5))
            ws.write_formula(r, 8, f"=PERCENTILE({rng},0.975)", vf, np.percentile(v, 97.5))
            ws.write_formula(r, 9, f"=SUMPRODUCT(--({rng}>=D{x}))", integer, beat)
            ws.write_formula(r, 10, f"=IF(STDEV({rng})=0,0,(D{x}-E{x})/STDEV({rng}))", z_f,
                             (obs - v.mean()) / sd if sd else 0)
            ws.write_formula(r, 11, f"=(J{x}+1)/(COUNT({rng})+1)", p_f, p)
            ws.write_formula(r, 12, f'=IF(L{x}<{alpha_ref},"Yes","No")', yesno,
                             "Yes" if p < ALPHA else "No")
            summary[(name, k, m)] = (obs, v.mean(), p)
        for crit, fmt in (('"Yes"', good), ('"No"', bad)):
            ws.conditional_format(first, 12, first + 8, 12,
                                  {"type": "cell", "criteria": "==", "value": crit, "format": fmt})
        return first + 9

    row = 5
    for name in TESTED:
        row = table(row, name) + 2
    notes = [
        "p-value = (random runs that match or beat TSF + 1) / (random runs + 1). "
        f"With {runs:,} runs, the lowest possible p-value is {1 / (runs + 1):.4f}.",
        "Main test: EV with the random price entry. The other tests are reported beside it. All tests share "
        "the same TSF trades, so they are not independent confirmations of each other.",
        "Edge = TSF minus the random average, in percentage points. TSF compared with random = "
        "TSF / random average - 1.",
        "EV per 30 days held shows whether the edge per trade survives the time each trade ties up capital. "
        "See Trade outcomes for days held, winner and forced-close returns, and large losses.",
        f"Capped EV limits every TSF and random return to between -{CAP:.0%} and +{CAP:.0%} after costs, so a few "
        "very large gains or losses cannot decide the result.",
    ]
    for i, t in enumerate(notes):
        ws.write(row + i, 0, t, F())
    ws.freeze_panes(5, 0)
    ws.set_landscape()
    ws.fit_to_pages(1, 1)

    # ---- Trade outcomes: TSF against random entry, with the better direction stated
    ot.set_column(0, 0, 10)
    ot.set_column(1, 1, 15)
    ot.set_column(2, 10, 15)
    ot.write(0, 0, "Trade outcomes: TSF and random entry", title)
    ot.write(1, 0, "Random values are averages of the random runs. Returns are after trading costs. "
                   "Days are calendar days from entry to exit.", sub)
    ot.write(2, 0, "TSF advantage is positive when TSF is better and negative when TSF is worse, whichever way "
                   "the measure runs.", sub)
    # +1: higher is better for TSF; -1: lower is better for TSF
    better = {"days": -1, "win": 1, "loss": 1, "big": -1}
    rows_o = [("days", "Average days held (fewer is better)"),
              ("win", "Average return of trades that reached the target (higher is better)"),
              ("loss", "Average return of forced closes (a smaller loss is better)"),
              ("big", f"Share of trades that lost {-BIG_LOSS:.0%} or more (lower is better)")]
    adv_fmt = {"days": F(num_format='+0.0" days";-0.0" days";0.0" days"', **box),
               "win": points, "loss": points, "big": points}
    top = 4
    for name, heading in rows_o:
        ot.write(top, 0, heading, h2)
        for c, t in enumerate(["Profit target", "Random entry", "TSF", "Average random", "TSF advantage",
                               "Random range: low (2.5%)", "Random range: high (97.5%)",
                               "p-value: TSF better", "p-value: TSF worse", "Result"]):
            ot.write(top + 1, c, t, head)
        ot.set_row(top + 1, 32)
        vf, _ = value_fmt[name]
        x_i = MEASURES.index(name)
        sign, scale = better[name], (1 if name == "days" else 100)
        for j, (k, m) in enumerate(tests):
            r = top + 2 + j
            v = res[:, x_i, m, k]
            v = v[~np.isnan(v)]
            obs = tsf[k][name]
            rng = runs_range(name, j)
            # Runs at least as good as TSF, and runs at least as bad as TSF
            as_good = int((sign * v >= sign * obs).sum())
            as_bad = int((sign * v <= sign * obs).sum())
            p_better = (as_good + 1) / (len(v) + 1)
            p_worse = (as_bad + 1) / (len(v) + 1)
            if p_better < ALPHA:
                result = "TSF better"
            elif p_worse < ALPHA:
                result = "TSF worse"
            else:
                result = "No significant difference"
            ot.write(r, 0, TARGETS[k], target_f)
            ot.write(r, 1, MODE_LABELS[MODES[m]], text)
            ot.write(r, 2, obs, vf)
            ot.write_formula(r, 3, f"=AVERAGE({rng})", vf, v.mean())
            ot.write(r, 4, sign * (obs - v.mean()) * scale, adv_fmt[name])
            ot.write_formula(r, 5, f"=PERCENTILE({rng},0.025)", vf, np.percentile(v, 2.5))
            ot.write_formula(r, 6, f"=PERCENTILE({rng},0.975)", vf, np.percentile(v, 97.5))
            ot.write(r, 7, p_better, p_f)
            ot.write(r, 8, p_worse, p_f)
            ot.write(r, 9, result, F(bold=True, **box))
            summary[(name, k, m)] = (obs, float(v.mean()), p_better, p_worse, result)
        ot.conditional_format(top + 2, 9, top + 10, 9, {"type": "cell", "criteria": "==",
                              "value": '"TSF better"', "format": good})
        ot.conditional_format(top + 2, 9, top + 10, 9, {"type": "cell", "criteria": "==",
                              "value": '"TSF worse"', "format": bad})
        top += 13
    ot.write(top, 0, "p-value: TSF better = (random runs at least as good as TSF + 1) / (random runs + 1). "
                     "p-value: TSF worse = (random runs at least as bad as TSF + 1) / (random runs + 1). "
                     f"Result names a direction only when its p-value is below {ALPHA}.", F())

    # ---- By year (no p-values)
    yr.set_column(0, 1, 12)
    yr.set_column(2, 9, 14)
    yr.write(0, 0, "Results by entry year", title)
    yr.write(1, 0, "Baseline: random price entry on every eligible day of the same year in the same stocks, "
                   "weighted by TSF's number of trades in each stock. EV is after trading costs.", sub)
    yr.write(2, 0, "This baseline is not the main test. It uses every eligible day of the year and does not keep "
                   "TSF's clustering of trades on the same days, so its edges differ from the edges on the Results "
                   "sheet and have no p-values. TSF entries end on August 20, 2026.", sub)
    for c, t in enumerate(["Profit target", "Entry year", "TSF distinct trades", "TSF EV", "Baseline EV",
                           "Edge (percentage points)", "TSF reached target", "Baseline reached target",
                           "Edge (percentage points)"]):
        yr.write(4, c, t, head)
    yr.set_row(4, 45)
    for i, b in enumerate(info["by_year"]):
        r, x = 5 + i, 6 + i
        yr.write(r, 0, b["target"], target_f)
        yr.write(r, 1, b["year"], year_f)
        yr.write(r, 2, b["trades"], integer)
        yr.write(r, 3, b["tsf_ev"], pct)
        yr.write(r, 4, b["base_ev"], pct)
        yr.write_formula(r, 5, f"=(D{x}-E{x})*100", points, (b["tsf_ev"] - b["base_ev"]) * 100)
        yr.write(r, 6, b["tsf_hit"], pct)
        yr.write(r, 7, b["base_hit"], pct)
        yr.write_formula(r, 8, f"=(G{x}-H{x})*100", points, (b["tsf_hit"] - b["base_hit"]) * 100)
    yr.freeze_panes(5, 0)

    # ---- By group: sector, entry price, and stocks that stopped trading (random price entry)
    bg.set_column(0, 0, 26)
    bg.set_column(1, 11, 13)
    bg.write(0, 0, "Results by group", title)
    bg.write(1, 0, "Random price entry. Each group compares its TSF trades with the random trades made from the "
                   "same TSF trades in the main test. The entry price is the average TSF entry price of the "
                   "trades opened in a stock on one date.", sub)
    top = 3
    for g in GROUPINGS:
        names = info["group_names"][g]
        bg.write(top, 0, GROUPING_LABELS[g], h2)
        for c, t in enumerate(["Group", "Profit target", "TSF distinct trades", "TSF EV", "Average random EV",
                               "EV edge (percentage points)", "EV p-value", "TSF reached target",
                               "Average random reached target", "Target rate edge (percentage points)",
                               "Target rate p-value"]):
            bg.write(top + 1, c, t, head)
        bg.set_row(top + 1, 45)
        r = top + 2
        for i, gname in enumerate(names):
            for k in range(3):
                d = extra["groups"][g][i][k]
                bg.write(r, 0, gname, text)
                bg.write(r, 1, TARGETS[k], target_f)
                bg.write(r, 2, d["trades"], integer)
                if not d["trades"]:
                    r += 1
                    continue
                for c0, key in ((3, "ev"), (7, "hit")):
                    obs, v = d[key]
                    _, pv = p_value(v, obs)
                    bg.write(r, c0, obs, pct)
                    bg.write(r, c0 + 1, v.mean(), pct)
                    bg.write(r, c0 + 2, (obs - v.mean()) * 100, points)
                    bg.write(r, c0 + 3, pv, p_f)
                r += 1
        top = r + 2
    bg.write(top, 0, "p-value = (random runs that match or beat TSF in the group + 1) / (random runs + 1). "
                     "Groups with few trades give wide random ranges and large p-values.", F())

    # ---- By stock: how widely the edge is spread (random price entry)
    bs.set_column(0, 1, 14)
    bs.set_column(2, 12, 13)
    bs.write(0, 0, "Results by stock", title)
    bs.write(1, 0, "Random price entry. Average random EV is the mean over all random runs of the random trades "
                   "made from each stock's TSF trades. Edge share is the stock's TSF trades times its edge, as a "
                   "share of the sum over all stocks.", sub)
    for c, t in enumerate(["Profit target", "Stocks with TSF trades", "Stocks where TSF EV is higher",
                           "Share of stocks where TSF EV is higher", "Edge share of the 10 largest contributors",
                           "Edge share of the 50 largest contributors"]):
        bs.write(3, c, t, head)
    bs.set_row(3, 45)
    for k in range(3):
        st = extra["stocks"][k]
        bs.write(4 + k, 0, TARGETS[k], target_f)
        bs.write(4 + k, 1, st["n"], integer)
        bs.write(4 + k, 2, st["ahead"], integer)
        bs.write(4 + k, 3, st["ahead"] / st["n"] if st["n"] else 0, pct)
        bs.write(4 + k, 4, st["top10"], pct)
        bs.write(4 + k, 5, st["top50"], pct)
    hdr = ["Ticker", "Sector"]
    for t in TARGETS:
        hdr += [f"{t:.0%} TSF trades", f"{t:.0%} TSF EV", f"{t:.0%} Average random EV", f"{t:.0%} Edge (points)"]
    for c, t in enumerate(hdr):
        bs.write(9, c, t, head)
    bs.set_row(9, 45)
    order = extra["stock_order"]
    for j, s_i in enumerate(order):
        r = 10 + j
        bs.write(r, 0, info["tickers"][s_i], text)
        bs.write(r, 1, info["stock_sector"][s_i], text)
        for k in range(3):
            st = extra["stocks"][k]
            c0 = 2 + 4 * k
            n_tr = st["trades"][s_i]
            bs.write(r, c0, n_tr, integer)
            if n_tr:
                bs.write(r, c0 + 1, st["tsf"][s_i], pct)
                bs.write(r, c0 + 2, st["rand"][s_i], pct)
                bs.write(r, c0 + 3, (st["tsf"][s_i] - st["rand"][s_i]) * 100, points)
    bs.freeze_panes(10, 1)
    bs.autofilter(9, 0, 9 + len(order), len(hdr) - 1)

    # ---- Charts: EV distributions, with TSF marked in its own color
    ch.write(0, 0, "Random EV per run compared with TSF EV, after trading costs", title)
    ch.write(1, 0, "Blue bars count the random runs at each EV. The orange bar marks TSF's EV.", sub)
    bins, base_col = 40, 30
    for j, (k, m) in enumerate(tests):
        v, obs = res[:, 0, m, k], tsf[k]["ev"]
        lo, hi = min(v.min(), obs), max(v.max(), obs)
        pad = (hi - lo) * 0.02 or 1e-6
        edges = np.linspace(lo - pad, hi + pad, bins + 1)
        n = np.histogram(v, edges)[0]
        mark = np.zeros(bins)
        mark[min(bins - 1, np.searchsorted(edges, obs, "right") - 1)] = n.max()
        c = base_col + j * 3
        name = f"{TARGETS[k]:.0%} target, {MODE_LABELS[MODES[m]].lower()}"
        ch.write(0, c, f"EV: {name}", F(bold=True))
        ch.write(0, c + 1, "Random runs", F(bold=True))
        ch.write(0, c + 2, "TSF", F(bold=True))
        ch.write_column(1, c, (edges[:-1] + edges[1:]) / 2, F(num_format="0.00%"))
        ch.write_column(1, c + 1, n, plain_int)
        ch.write_column(1, c + 2, mark, plain_int)
        g = wb.add_chart({"type": "column"})
        cats = ["Charts", 1, c, bins, c]
        g.add_series({"name": "Random runs", "categories": cats, "values": ["Charts", 1, c + 1, bins, c + 1],
                      "fill": {"color": "#7C9CC4"}, "border": {"none": True}, "gap": 5, "overlap": 100})
        g.add_series({"name": "TSF EV", "categories": cats, "values": ["Charts", 1, c + 2, bins, c + 2],
                      "fill": {"color": "#E07B00"}, "border": {"none": True}})
        font = {"name": "Arial", "size": 9}
        g.set_title({"name": f"{name} (p = {summary[('ev', k, m)][2]:.4f})", "overlay": False,
                     "name_font": {"name": "Arial", "size": 11}})
        g.set_x_axis({"interval_unit": 8, "interval_tick": 8, "num_font": font, "num_format": "0.00%",
                      "label_position": "low"})
        g.set_y_axis({"num_font": font, "major_gridlines": {"visible": True, "line": {"color": "#E3E6EA"}},
                      "name": "Random runs", "name_font": font})
        g.set_legend({"position": "bottom", "font": font})
        g.set_size({"width": 470, "height": 290})
        ch.insert_chart(3 + k * 15, m * 7, g, {"x_offset": m * 34})

    # ---- Method
    md.set_column(0, 0, 26)
    md.set_column(1, 1, 105)
    md.write(0, 0, "Method", title)
    rows = [
        ("Question", "Is TSF's EV per trade higher than the EV from buying the same stocks, the same number of "
                     "times, on random dates with identical exits?"),
        ("Sample period", f"TSF entries from {info['tsf_first_entry']:%B %-d, %Y} through "
                          f"{info['tsf_last_entry']:%B %-d, %Y}. Prices through {info['last_price_day']:%B %-d, %Y}."),
        ("Distinct trade", "One trade for each combination of entry date, stock, entry price to the cent, and "
                           "profit target."),
        ("Trade count", "Every random run opens the same number of trades in each stock as TSF, at each profit "
                        "target."),
        ("Random dates", f"Each run starts the {info['calendar_days']:,}-day trading calendar at a random day, cuts "
                         f"it into blocks of {info['block']} trading days (about {MAX_DAYS} calendar days), and "
                         "shuffles the blocks. Every stock uses the same shuffled calendar in a run. Trades TSF "
                         "opened on one day in one stock move to the same new date."),
        ("Reason for blocks", "Stocks often fall together, so TSF trades cluster on the same days. Shuffling blocks "
                              "keeps that clustering in the random trades. Without it, random EV would barely vary "
                              "and p-values would be too low."),
        ("Missing dates", "If a stock has no usable price on its new date, the run draws another date from that "
                          "stock's own history."),
        ("Random price entry", f"Each random trade draws its own entry price from {PRICE_STEPS} equally spaced "
                               "prices between the low and high of its date. Every price is equally likely."),
        ("Open and close entries", "Each random trade enters at the open or the close of its date. All three entry "
                                   "methods use the same random dates in a run."),
        ("Profit target exit", "The trade exits at 5%, 7%, or 10% above its entry price. If the stock opens above "
                               "the target, the trade exits at the open. The first possible exit is the trading "
                               "day after entry."),
        ("Forced close", f"A trade that has not reached its target closes at the closing price on the first trading "
                         f"day at least {MAX_DAYS} calendar days after entry."),
        ("EV per trade", f"The average return of all trades after trading costs, including forced closes. The cost is "
                         f"{TRANSACTION_COST_PCT:.1%} on each buy and {TRANSACTION_COST_PCT:.1%} on each sell, for TSF "
                         "and random trades."),
        ("Excluded tickers", "Tickers named with --exclude are removed from the TSF trades and the price file before "
                             "anything is calculated, so they are in neither the TSF trades nor the random trades. "
                             "This study excluded: " + (", ".join(exclude) or "none") + "."),
        ("Days held", "Calendar days from the entry date to the exit date. TSF days come from the recorded exits."),
        ("EV per 30 days held", "EV per trade divided by average days held, times 30. It tests whether the edge per trade "
                            "survives the time each trade ties up capital."),
        ("Winner and forced-close returns", "The average return, after costs, of trades that reached the target "
                                            "and of trades that ended in a forced close."),
        ("Large losses", f"The share of trades whose return after costs was below {BIG_LOSS:.0%}."),
        ("Capped EV", f"EV with every return, TSF and random, limited to between -{CAP:.0%} and +{CAP:.0%} after "
                      "trading costs. It tests whether the edge depends on a few extreme trades."),
        ("By group", "Sector, entry price band (under $5, $5 to $10, $10 to $50, $50 and over), and whether the "
                     "stock kept trading. Each group is compared with the random trades made from its own TSF trades "
                     "in the main test, with p-values. Sectors come from stock_sectors.parquet."),
        ("By stock", "For each stock, TSF EV against the average random EV of the random trades made from that "
                     "stock's TSF trades, and the share of the total edge that the largest contributors provide."),
        ("Trade outcome tests", "Each trade outcome is tested in both directions against the random runs. TSF "
                                "advantage is positive when TSF is better: fewer days held, a higher winner return, "
                                "a smaller forced-close loss, or fewer large losses."),
        ("Results by entry year", "TSF trades entered in each year, compared with random price entry on every "
                                  "eligible day of that year in the same stocks, weighted by TSF's number of trades "
                                  "in each stock. This is descriptive and has no p-values."),
        ("Stock coverage", f"A stock counts as stopped if its prices end more than {STOPPED_GAP_DAYS} days before the "
                           "last price date, and as started late if they begin more than "
                           f"{STOPPED_GAP_DAYS} days after the entry start date. Counts are on the Checks sheet. "
                           "Stocks that were never in the data cannot be counted here."),
        ("Edge", "TSF's result minus the average random result, in percentage points."),
        ("TSF compared with random", "TSF's result divided by the average random result, minus 1."),
        ("Reached target", f"The percentage of trades that reached the profit target within {MAX_DAYS} days."),
        ("p-value", "(Random runs that match or beat TSF + 1) / (random runs + 1). Each test is one-sided."),
        ("Separate tests", "Each p-value applies to its own test. The tests share stocks, dates, and TSF trades, so "
                           "they are not independent confirmations of each other."),
        ("Random seed", f"This study used seed {seed}. The seed sets every random date and random price. A different "
                        "seed produces a different set of random runs against the same TSF trades, so another seed "
                        "checks the precision of the random runs, not a separate replication of the result."),
        ("Reproducing the study", f"Put the two input files in the same folder as the script and run: {COMMAND}. The "
                                  "SHA-256 values on the Checks sheet confirm that the input files are identical. Use "
                                  "the NumPy version listed there, because other versions may draw different random "
                                  "numbers."),
    ]
    for i, (a, b) in enumerate(rows):
        md.write(2 + i, 0, a, F(bold=True, valign="top"))
        md.write(2 + i, 1, b, note)
        md.set_row(2 + i, 15 * (1 + len(b) // 112) + 4)

    # ---- Checks
    ck.set_column(0, 0, 68)
    ck.set_column(1, 1, 72)
    ck.write(0, 0, "Data checks and settings", title)
    left = F(align="left", num_format="#,##0")
    for i, (a, b) in enumerate(checks):
        ck.write(2 + i, 0, a, F(bold=True))
        ck.write(2 + i, 1, b, left)
    ws.activate()
    wb.close()
    return summary


# =============================================================================
# MAIN
# =============================================================================

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=9999)
    ap.add_argument("--seed", type=int, default=20261224)
    ap.add_argument("--workers", type=int, default=os.cpu_count() or 1)
    ap.add_argument("--exclude", default="SUNE", help="tickers separated by commas, or none")
    a = ap.parse_args()
    seed, runs = a.seed, a.runs
    exclude = [] if a.exclude.strip().lower() in ("", "none") else \
        sorted({x.strip().upper() for x in a.exclude.split(",") if x.strip()})
    if runs < 2 or seed < 0 or a.workers < 1:
        sys.exit("Use at least 2 runs, a seed of 0 or higher, and at least 1 worker.")
    import xlsxwriter  # noqa: F401  (stop now, not after the runs, if it is missing)
    name_outputs(seed, runs, exclude)
    started = datetime.now().astimezone().isoformat(timespec="seconds")
    say(f"TSF significance study {VERSION}, run ID {RUN_ID}")
    say(f"RANDOM SEED: {seed}")
    say(f"Random runs per test: {runs:,}")
    say(f"Excluded tickers: {', '.join(exclude) or 'none'}")
    say(f"To reproduce these runs: {COMMAND}")
    say(f"Workers: {a.workers}, Python {sys.version.split()[0]}, NumPy {np.__version__}")
    began = time.time()
    work = Path(tempfile.mkdtemp(prefix="tsf_study_"))
    try:
        say("Reading the two input files")
        trades, prices, meta = load(exclude)
        say("Calculating the exit of every possible random trade")
        tsf, info = prepare(trades, prices, meta, work)
        del trades, prices
        used, matched = info["trades_used"], info["exit_matches"]
        say(f"  TSF exits that match the recorded exits: {matched:,} of {used:,}")
        say(f"Running {runs:,} random runs with {a.workers} workers")
        res, redrawn, gres, stock_mean = run_all(work, seed, runs, a.workers)
    finally:
        shutil.rmtree(work, ignore_errors=True)

    extra = build_extra(tsf, info, gres, stock_mean)

    # Returns after trading costs. EV per day held uses EV after costs.
    for name in ("ev", "win", "loss", "evcap"):
        x = MEASURES.index(name)
        res[:, x] = after_costs(res[:, x])
    res[:, MEASURES.index("epd")] = 30 * res[:, MEASURES.index("ev")] / res[:, MEASURES.index("days")]
    for t in tsf:
        for key in ("ev", "win", "loss", "evcap"):
            t[key] = after_costs(t[key])
        t["epd"] = 30 * t["ev"] / t["days"]
    for b in info["by_year"]:
        b["tsf_ev"], b["base_ev"] = after_costs(b["tsf_ev"]), after_costs(b["base_ev"])

    checks = [
        ("Run ID", RUN_ID),
        ("Random seed", str(seed)),
        ("Command that reproduces these runs", COMMAND),
        ("Study started", started),
        ("TSF entries, first and last", f"{info['tsf_first_entry']} to {info['tsf_last_entry']}"),
        ("Last price date", str(info["last_price_day"])),
        ("Stocks with TSF trades", info["stocks"]),
        ("Stocks in the price file", info["stocks_in_price_file"]),
        (f"Stocks whose prices end more than {STOPPED_GAP_DAYS} days before the last price date",
         info["stocks_stopped"]),
        ("TSF distinct trades in those stocks", info["trades_in_stopped"]),
        (f"Stocks whose prices begin more than {STOPPED_GAP_DAYS} days after the entry start date",
         info["stocks_started_late"]),
        ("TSF distinct trades in the input file", info["trades_in_file"]),
        ("Excluded tickers", ", ".join(exclude) or "none"),
        ("TSF distinct trades removed with the excluded tickers", info["trades_excluded"]),
        ("TSF distinct trades used", used),
        (f"Removed: no price {MAX_DAYS} days after entry", info["trades_after_exclusion"] - used),
        ("TSF exits recalculated from daily prices that match the record",
         f"{matched:,} of {used:,} ({matched / used:.4%})"),
        ("Price rows skipped for a missing or zero price", info["bad_price_rows"]),
        ("Average share of random trades given a redrawn date", f"{redrawn:.2%}"),
        ("Trading cost deducted from TSF and random trades",
         f"{TRANSACTION_COST_PCT:.1%} on each buy and {TRANSACTION_COST_PCT:.1%} on each sell"),
        ("Random runs per test", runs),
        ("Block length in trading days", info["block"]),
        ("Data exported from Neon (UTC)", meta.get("exported_at_utc", "Not recorded")),
        ("Study completed", datetime.now().astimezone().isoformat(timespec="seconds")),
        ("Study script", f"tsf_significance_study_{VERSION}.py"),
        ("Python and NumPy versions", f"{sys.version.split()[0]} and {np.__version__}"),
        ("Workers", a.workers),
        ("SHA-256 of tsf_distinct_trades.parquet", sha256(TRADES_FILE)),
        ("SHA-256 of daily_prices.parquet", sha256(PRICES_FILE)),
        ("Sector file", info["sectors_file"]),
        ("SHA-256 of stock_sectors.parquet", sha256(SECTORS_FILE) if SECTORS_FILE.exists() else "not found"),
    ]
    say("\nChecks and settings")
    for name, value in checks:
        say(f"  {name}: {value:,}" if isinstance(value, int) else f"  {name}: {value}")
    write_runs(res, seed, tsf)
    write_group_runs(gres, info, seed)
    summary = write_workbook(tsf, res, info, checks, seed, exclude, extra)

    say(f"\nCOMPLETE in {(time.time() - began) / 60:.1f} min\n")
    for name in TESTED:
        label = MEASURE_LABELS[name]
        d = 2
        say(f"{label:<18}{'Entry':<15}{'TSF':>10}{'Random':>10}{'Edge':>13}{'vs random':>11}{'p-value':>10}")
        for k, t in enumerate(TARGETS):
            for m, mode in enumerate(MODES):
                o, r, p = summary[(name, k, m)][:3]
                say(f"{f'{t:.0%} target':<18}{MODE_LABELS[mode]:<15}{o:>10.{d}%}{r:>10.{d}%}"
                    f"{(o - r) * 100:>+9.{d}f} pts{(f'{o / r - 1:+.1%}' if r > 0 else 'n/a'):>11}{p:>10.4f}")
        say()
    say("Trade outcomes, random price entry (TSF / average random)")
    say(f"{'':<12}{'Days held':>18}{'Winner return':>20}{'Forced-close return':>24}"
        f"{f'Lost {-BIG_LOSS:.0%}+':>20}")
    for k, t in enumerate(TARGETS):
        cells = []
        for name in ("days", "win", "loss", "big"):
            o, r = summary[(name, k, 0)][:2]
            cells.append(f"{o:.1f} / {r:.1f}" if name == "days" else f"{o:.2%} / {r:.2%}")
        say(f"{f'{t:.0%} target':<12}{cells[0]:>18}{cells[1]:>20}{cells[2]:>24}{cells[3]:>20}")
    say()
    say("TSF EV by entry year, against random price entry in the same stocks and year")
    for k, t in enumerate(TARGETS):
        line = "  ".join(f"{b['year']} {(b['tsf_ev'] - b['base_ev']) * 100:+.2f}"
                         for b in info["by_year"] if b["target"] == t)
        say(f"  {t:.0%} target, edge in points: {line}")
    say()
    say(f"Wrote:\n  {XLSX_FILE.name}\n  {RUNS_FILE.name}\n  {GROUPS_FILE.name}\n  {LOG_FILE.name}")




if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        say("STOPPED before the study finished")
        sys.exit(1)
    except SystemExit as e:
        if isinstance(e.code, str):
            say(f"STOPPED: {e.code}")
            sys.exit(1)
        raise
    except Exception:
        say("FAILED\n" + traceback.format_exc())
        sys.exit(1)
