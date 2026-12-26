#!/usr/bin/env python3
"""
tsf_study_validation_v3.py

Validates tsf_significance_study_v10.py with simulated data. It does not read
the TSF trades or the study prices.

Check 1, exits: compares the study's exit calculations with a separate
day-by-day calculation written without the study's code, for the
return, whether the target was reached, and the days held.

Check 2, false positives: simulates datasets in which entry dates have no
relationship to later returns, runs the study's test on each one, and reports
how often p < 0.05 for EV, target rate, and EV per day held. A correctly
sized test reports about 5%.

Put this file in the same folder as tsf_significance_study_v10.py.

Requires: numpy, pyarrow
Usage:    python3 tsf_study_validation_v3.py
Options:  --datasets 1000   --runs 199   --workers <CPU cores>
Writes:   tsf_study_validation_<timestamp>.txt
"""

import argparse
import os
import shutil
import tempfile
from concurrent.futures import ProcessPoolExecutor
from datetime import date, datetime
from pathlib import Path

import numpy as np

import tsf_significance_study_v10 as study

EPOCH = date(1970, 1, 1)
STOCKS = 30
FIRST = (date(2021, 1, 4) - EPOCH).days
LAST = (date(2026, 12, 24) - EPOCH).days
CUTOFF = (date(2026, 8, 20) - EPOCH).days
META = {"entry_start_date": "2021-01-01", "entry_cutoff_date": "2026-08-20"}


def simulated_data(seed):
    """Prices share a market factor. Entries cluster on market declines, enter
    at the close, and have no relationship to later returns. One stock in ten
    starts late, and one in 25 stops trading early."""
    g = np.random.default_rng(seed)
    days = np.array([d for d in range(FIRST, LAST + 1) if (d + 3) % 7 < 5])
    n = len(days)
    market = g.normal(0.0003, 0.011, n)
    p = {k: [] for k in ("ticker", "day", "open", "high", "low", "close")}
    t = {k: [] for k in ("ticker", "entry", "entry_price", "profit_target", "exit",
                         "exit_price", "gross_return")}
    for s in range(STOCKS):
        daily = market * g.uniform(0.5, 1.6) + g.normal(0, 0.018, n)
        close = 50 * np.exp(np.cumsum(daily))
        open_ = np.r_[50, close[:-1]] * np.exp(g.normal(0, 0.006, n))
        high = np.maximum(open_, close) * np.exp(np.abs(g.normal(0, 0.006, n)))
        low = np.minimum(open_, close) * np.exp(-np.abs(g.normal(0, 0.006, n)))
        a = g.integers(100, 900) if s % 10 == 0 else 0
        b = n - g.integers(50, 600) if s % 25 == 3 else n
        d, o, h, l, c = (x[a:b] for x in (days, open_, high, low, close))
        name = f"S{s:03d}"
        for k, v in zip(p, (np.full(len(d), name), d, o, h, l, c)):
            p[k].append(v)
        chance = np.clip(0.12 - market[a:b] * 9, 0.02, 0.9)
        i = np.flatnonzero((g.random(len(d)) < chance) & (d <= CUTOFF))
        last = np.searchsorted(d, d[i] + study.MAX_DAYS)
        i, last = i[last < len(d)], last[last < len(d)]
        for target in study.TARGETS:
            x, xp, _ = study.simulate(o, h, c, i + 1, last, c[i], np.full(len(i), target))
            for k, v in zip(t, (np.full(len(i), name), d[i], c[i], np.full(len(i), target),
                                d[x], xp, xp / c[i] - 1)):
                t[k].append(v)
    join = lambda q: {k: np.concatenate(v) for k, v in q.items()}
    return join(t), join(p)


def prepared(seed):
    work = Path(tempfile.mkdtemp(prefix="tsf_validation_"))
    trades, prices = simulated_data(seed)
    tsf, _ = study.prepare(trades, prices, META, work)
    study.W.clear()
    study.init_worker(work, seed)
    return work, tsf, prices


def quiet():
    study.say = lambda *_: None


def separate_exit(rows, k, price, target):
    """Walk forward one day at a time. Rows are (day, open, high, low, close)."""
    for day, open_, high, _, close in rows[k + 1:]:
        if high >= price * (1 + target):
            return max(open_, price * (1 + target)) / price - 1, True, day - rows[k][0]
        if day >= rows[k][0] + 120:
            return close / price - 1, False, day - rows[k][0]
    return None


def check_exits(samples=5000):
    quiet()
    work, _, prices = prepared(1)
    try:
        W, g = study.W, np.random.default_rng(0)
        rows = {}
        for r in zip(*(prices[k].tolist() for k in ("ticker", "day", "open", "high", "low", "close"))):
            rows.setdefault(r[0], []).append(r[1:])
        calendar = sorted({r[0] for v in rows.values() for r in v if r[0] <= CUTOFF})
        names, tested, wrong = sorted(rows), 0, 0
        while tested < samples:
            s, target_i, mode = g.integers(len(names)), g.integers(3), g.integers(3)
            stock = rows[names[s]]
            k = int(g.integers(len(stock)))
            day, open_, _, low, close = stock[k]
            high = stock[k][2]
            if day > CUTOFF:
                continue
            c = calendar.index(day)
            cell = s * W["n_d"] + c
            if stock[-1][0] < day + 120:
                wrong += bool(W["eligible"][s, c])
                tested += 1
                continue
            if mode == 0:
                step = int(g.integers(study.PRICE_STEPS))
                price = low + (high - low) * (step + 0.5) / study.PRICE_STEPS
                value = W["rand"][target_i][cell * study.PRICE_STEPS + step]
                held = W["rand_days"][target_i][cell * study.PRICE_STEPS + step]
            else:
                price = open_ if mode == 1 else close
                value = W["fixed"][cell, mode - 1, target_i]
                held = W["fixed_days"][cell, mode - 1, target_i]
            expected, hit, days = separate_exit(stock, k, price, study.TARGETS[target_i])
            wrong += (abs(expected - value) > 1e-6 or hit != (value >= study.T32[target_i])
                      or days != int(held))
            tested += 1
        return tested, int(wrong)
    finally:
        study.W.clear()
        shutil.rmtree(work, ignore_errors=True)


def one_dataset(args):
    seed, runs = args
    quiet()
    work, tsf, _ = prepared(seed)
    try:
        res = np.array([study.one_run(r)[1] for r in range(1, runs + 1)])
        ev = study.after_costs(res[:, study.MEASURES.index("ev")])
        hit = res[:, study.MEASURES.index("hit")]
        epd = ev / res[:, study.MEASURES.index("days")]
        t_ev = np.array([study.after_costs(t["ev"]) for t in tsf])
        t_hit = np.array([t["hit"] for t in tsf])
        t_epd = t_ev / np.array([t["days"] for t in tsf])
        out = [((v >= obs).sum(axis=0) + 1) / (runs + 1) for v, obs in ((ev, t_ev), (hit, t_hit), (epd, t_epd))]
        return np.array(out)
    finally:
        study.W.clear()
        shutil.rmtree(work, ignore_errors=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--datasets", type=int, default=1000)
    ap.add_argument("--runs", type=int, default=199)
    ap.add_argument("--workers", type=int, default=os.cpu_count() or 1)
    a = ap.parse_args()
    out = Path(__file__).resolve().parent / f"tsf_study_validation_{datetime.now():%Y-%m-%d_%H%M%S}.txt"

    def say(line=""):
        print(line, flush=True)
        with open(out, "a", encoding="utf-8") as f:
            f.write(line + "\n")

    say(f"Validation of tsf_significance_study_{study.VERSION}.py, NumPy {np.__version__}")
    tested, wrong = check_exits()
    say(f"Check 1, exits: {tested:,} simulated entries tested, {wrong:,} differences")
    say(f"Check 2, false positives: {a.datasets:,} datasets, {a.runs} random runs each, "
        f"dataset seeds 1001 to {1000 + a.datasets}")
    jobs = [(1001 + i, a.runs) for i in range(a.datasets)]
    p = []
    with ProcessPoolExecutor(a.workers) as pool:
        for r in pool.map(one_dataset, jobs, chunksize=2):
            p.append(r)
            if len(p) % 100 == 0:
                print(f"  {len(p):,} of {a.datasets:,} datasets", flush=True)
    p = np.array(p)
    for i, name in enumerate(("EV", "Reached target", "EV per day held")):
        say(f"\n{name}: share of datasets with p < 0.05")
        for m, mode in enumerate(study.MODES):
            cells = "  ".join(f"{t:.0%} target {(p[:, i, m, k] < 0.05).mean():.1%}"
                              for k, t in enumerate(study.TARGETS))
            say(f"  {study.MODE_LABELS[mode]:<13} {cells}")
        say(f"  All nine tests: {(p[:, i] < 0.05).mean():.1%}")


if __name__ == "__main__":
    main()
