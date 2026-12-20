#!/usr/bin/env python3
"""SahlPay.ma transaction generator.

Modes
  --mode file   : writes N events to a JSONL file (history for batch parts 2/3)
  --mode kafka  : publishes events in real time to topic `transactions`

Everything is seeded (--seed) so a run is reproducible. The generator
intentionally injects the "real world" artefacts required by the assignment:
  * ~5 %  late events (event_time up to 15 min behind emission time)
  * ~2 %  duplicate events (same tx_id + same status, identical payload)
  * shared devices  (one device used by many wallets)
  * circular transfers A -> B -> C -> A
  * collector accounts (many small incoming P2P transfers)
The injected entities are written to a ground-truth file so that the graph
analysis (part 6) can be evaluated separately.
"""
import argparse
import heapq
import json
import math
import os
import random
import sys
import time
from dataclasses import dataclass, field, asdict
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))

CITIES = {  # name: (population weight, lat, lon)
    "Casablanca": (30, 33.5731, -7.5898), "Rabat": (12, 34.0209, -6.8416),
    "Marrakech": (10, 31.6295, -7.9811), "Fes": (9, 34.0331, -5.0003),
    "Tanger": (9, 35.7595, -5.8340), "Agadir": (7, 30.4278, -9.5981),
    "Meknes": (6, 33.8935, -5.5473), "Oujda": (5, 34.6814, -1.9086),
    "Kenitra": (5, 34.2610, -6.5802), "Tetouan": (4, 35.5889, -5.3626),
}
CATEGORIES = ["grocery", "fuel", "telecom", "restaurant", "pharmacy", "e-commerce"]
CATEGORY_WEIGHTS = [30, 15, 10, 25, 12, 8]
CHANNELS = ["APP", "QR", "USSD"]
STATUSES = ["INITIATED", "AUTHORIZED", "COMPLETED", "REJECTED", "REVERSED"]
TS_FMT = "%Y-%m-%dT%H:%M:%SZ"
MERCHANT_NAMES = {
    "grocery": ["Epicerie", "Marjane Express", "Hanout", "Supermarche"],
    "fuel": ["Station Afriquia", "Station Total", "Station Petrom"],
    "telecom": ["Boutique Telecom", "Recharge Shop"],
    "restaurant": ["Cafe", "Restaurant", "Snack", "Pizzeria"],
    "pharmacy": ["Pharmacie"],
    "e-commerce": ["Shop en ligne", "Marketplace"],
}


@dataclass
class Config:
    seed: int = 42
    n_wallets: int = 2000
    p2m_ratio: float = 0.65            # share of P2M among organic transactions
    late_rate: float = 0.05
    max_late_seconds: int = 900        # 15 minutes
    duplicate_rate: float = 0.02
    reject_direct_rate: float = 0.06   # INITIATED -> REJECTED
    reject_after_auth_rate: float = 0.04
    reversal_rate: float = 0.015
    scenario_rate: float = 0.04        # share of tx slots used by injected scenarios
    n_shared_devices: int = 3
    accounts_per_shared_device: int = 9
    n_rings: int = 3
    n_collectors: int = 3
    collector_senders: int = 45
    legit_shared_device_rate: float = 0.03  # families sharing a phone (2 wallets) -> false-positive noise
    start_time: str = "2026-11-15T08:00:00Z"
    rate: float = 20.0                 # events / second (simulated clock in file mode)


# ---------------------------------------------------------------- reference data
def generate_merchants(seed: int = 42, n: int = 300):
    rnd = random.Random(seed)
    names = list(CITIES)
    weights = [CITIES[c][0] for c in names]
    out = []
    for i in range(1, n + 1):
        city = rnd.choices(names, weights)[0]
        cat = rnd.choices(CATEGORIES, CATEGORY_WEIGHTS)[0]
        _, lat, lon = CITIES[city]
        out.append({
            "merchant_id": f"M-{i:03d}",
            "name": f"{rnd.choice(MERCHANT_NAMES[cat])} {city} {i:03d}",
            "city": city, "category": cat,
            "latitude": round(lat + rnd.uniform(-0.05, 0.05), 6),
            "longitude": round(lon + rnd.uniform(-0.05, 0.05), 6),
        })
    return out


def load_merchants(path=None, seed=42):
    path = path or os.path.join(HERE, "merchants.json")
    if not os.path.exists(path):
        with open(path, "w", encoding="utf-8") as f:
            json.dump(generate_merchants(seed), f, ensure_ascii=False, indent=1)
    with open(path, encoding="utf-8") as f:
        return json.load(f)


# ---------------------------------------------------------------- generator
class Generator:
    """Yields (emission_time, event_dict) in emission order."""

    def __init__(self, cfg: Config, merchants):
        self.cfg = cfg
        self.rnd = random.Random(cfg.seed)
        self.merchants = merchants
        self.by_city = {}
        for m in merchants:
            self.by_city.setdefault(m["city"], []).append(m)
        # Zipf-like popularity: a few merchants get most of the payments
        self.merchant_w = {c: [1.0 / (i + 1) ** 0.8 for i in range(len(ms))] for c, ms in self.by_city.items()}
        self._build_population()
        self.tx_counter = 0
        self.heap = []
        self.seq = 0
        self.ground_truth = self._build_scenarios()

    # -- population: each wallet has a home city, a device and a few contacts
    def _build_population(self):
        r, c = self.rnd, self.cfg
        cities = list(CITIES)
        w = [CITIES[x][0] for x in cities]
        self.wallets, self.wallet_city, self.wallet_device, self.contacts = [], {}, {}, {}
        for i in range(c.n_wallets):
            wid = f"W-{10000 + i}"
            self.wallets.append(wid)
            self.wallet_city[wid] = r.choices(cities, w)[0]
            self.wallet_device[wid] = f"D-{r.getrandbits(24):06x}"
        # some families share one phone (2 wallets): legitimate shared devices
        for i in range(0, len(self.wallets) - 1, 2):
            if r.random() < c.legit_shared_device_rate:
                self.wallet_device[self.wallets[i + 1]] = self.wallet_device[self.wallets[i]]
        for wid in self.wallets:
            k = r.randint(3, 8)
            self.contacts[wid] = r.sample([x for x in self.wallets[:400] + self.wallets[-200:] if x != wid][:], k)

    def _new_wallet(self, idx):
        wid = f"W-{20000 + idx}"
        self.wallet_city[wid] = self.rnd.choices(list(CITIES), [CITIES[x][0] for x in CITIES])[0]
        self.wallet_device[wid] = f"D-{self.rnd.getrandbits(24):06x}"
        return wid

    def _build_scenarios(self):
        r, c = self.rnd, self.cfg
        gt = {"shared_device": [], "circular_transfer": [], "collector": []}
        idx = 0
        self.scenarios = []
        for s in range(c.n_shared_devices):
            dev = f"D-SH{s:03d}"
            accts = []
            for _ in range(c.accounts_per_shared_device):
                accts.append(self._new_wallet(idx)); idx += 1
            for a in accts:
                self.wallet_device[a] = dev
            gt["shared_device"].append({"device_id": dev, "wallets": accts})
            self.scenarios.append(("shared", accts))
        for s in range(c.n_rings):
            ring = [self._new_wallet(idx + j) for j in range(3)]; idx += 3
            gt["circular_transfer"].append({"wallets": ring})
            self.scenarios.append(("ring", ring))
        for s in range(c.n_collectors):
            col = self._new_wallet(idx); idx += 1
            senders = [self._new_wallet(idx + j) for j in range(c.collector_senders)]; idx += c.collector_senders
            gt["collector"].append({"wallet": col, "senders": senders})
            self.scenarios.append(("collector", (col, senders)))
        return gt

    # -- helpers
    def _amount(self, kind):
        mu, sigma = (4.8, 1.0) if kind == "P2M" else (5.5, 1.0)
        return round(min(max(self.rnd.lognormvariate(mu, sigma), 1.0), 15000.0), 2)

    @staticmethod
    def _fmt(ts):
        return ts.strftime(TS_FMT)

    def _make_tx(self, now, kind, payer, payee, city, amount, channel=None, status_plan=None):
        r, c = self.rnd, self.cfg
        self.tx_counter += 1
        tx_id = f"TX-{self.tx_counter:08d}"
        if channel is None:
            channel = (r.choices(CHANNELS, [25, 70, 5])[0] if kind == "P2M"
                       else r.choices(CHANNELS, [60, 15, 25])[0])
        base = {"tx_id": tx_id, "type": kind, "payer_wallet": payer, "payee_id": payee,
                "device_id": self.wallet_device[payer], "city": city, "channel": channel,
                "amount_mad": amount}
        plan = [("INITIATED", 0.0)]
        if status_plan == "completed" or (status_plan is None and r.random() > c.reject_direct_rate):
            plan.append(("AUTHORIZED", r.uniform(0.5, 3.0)))
            if status_plan == "completed" or r.random() > c.reject_after_auth_rate:
                t = plan[-1][1] + r.uniform(1, 15)
                plan.append(("COMPLETED", t))
                if status_plan is None and r.random() < c.reversal_rate:
                    plan.append(("REVERSED", t + r.uniform(60, 600)))
            else:
                plan.append(("REJECTED", plan[-1][1] + r.uniform(1, 10)))
        else:
            plan.append(("REJECTED", r.uniform(0.5, 4.0)))
        for status, off in plan:
            self.seq += 1
            heapq.heappush(self.heap, (now + timedelta(seconds=off), self.seq, dict(base, status=status)))

    def _organic(self, now):
        r, c = self.rnd, self.cfg
        payer = r.choice(self.wallets)
        city = self.wallet_city[payer]
        if r.random() < c.p2m_ratio:
            pool = self.by_city.get(city) if r.random() < 0.85 and city in self.by_city else None
            if pool:
                m = r.choices(pool, self.merchant_w[city])[0]
            else:
                m = r.choice(self.merchants)
            self._make_tx(now, "P2M", payer, m["merchant_id"], city, self._amount("P2M"))
        else:
            self._make_tx(now, "P2P", payer, r.choice(self.contacts[payer]), city, self._amount("P2P"))

    def _scenario(self, now):
        r = self.rnd
        kind, data = r.choice(self.scenarios)
        if kind == "shared":      # many wallets, one device, normal-looking P2M payments
            w = r.choice(data)
            m = r.choice(self.merchants)
            self._make_tx(now, "P2M", w, m["merchant_id"], self.wallet_city[w], self._amount("P2M"), status_plan="completed")
        elif kind == "ring":      # A -> B -> C -> A with ~constant amount (layering pattern)
            i = r.randrange(3)
            a, b = data[i], data[(i + 1) % 3]
            amt = round(r.uniform(900, 1100), 2)
            self._make_tx(now, "P2P", a, b, self.wallet_city[a], amt, status_plan="completed")
        else:                     # collector: many small transfers
            col, senders = data
            s = r.choice(senders)
            self._make_tx(now, "P2P", s, col, self.wallet_city[s], round(r.uniform(5, 50), 2), status_plan="completed")

    def stream(self, start, rate, realtime=False):
        """Yield (emission_ts, event) one per tick (1/rate s). Handles late + duplicate events."""
        r, c = self.rnd, self.cfg
        clock = start
        step = timedelta(seconds=1.0 / rate)
        while True:
            if not self.heap or self.heap[0][0] > clock:
                if r.random() < c.scenario_rate:
                    self._scenario(clock)
                else:
                    self._organic(clock)
            ts, _, ev = heapq.heappop(self.heap)
            ev = dict(ev)
            emit = max(ts, clock)
            ev_time = emit
            if r.random() < c.late_rate:                 # phone was offline: event_time is in the past
                ev_time = emit - timedelta(seconds=r.uniform(60, c.max_late_seconds))
            ev["event_time"] = self._fmt(ev_time)
            yield emit, ev
            if r.random() < c.duplicate_rate:            # at-least-once delivery duplicate
                yield emit, dict(ev)
            clock += step
            if realtime:
                delay = (clock - datetime.now(timezone.utc)).total_seconds()
                if delay > 0:
                    time.sleep(delay)


def generate_events(n, cfg: Config = None, merchants=None):
    """Deterministic list of n events (used by tests and file mode)."""
    cfg = cfg or Config()
    merchants = merchants or load_merchants(seed=cfg.seed)
    g = Generator(cfg, merchants)
    start = datetime.strptime(cfg.start_time, TS_FMT).replace(tzinfo=timezone.utc)
    out = []
    for _, ev in g.stream(start, cfg.rate):
        out.append(ev)
        if len(out) >= n:
            break
    return out, g.ground_truth


# ---------------------------------------------------------------- CLI
def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--mode", choices=["file", "kafka"])
    p.add_argument("--n", type=int, default=50000, help="number of events (file mode / optional cap in kafka mode)")
    p.add_argument("--rate", type=float, default=20.0, help="events per second")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--out", default="transactions_history.jsonl")
    p.add_argument("--truth-out", default="ground_truth.json")
    p.add_argument("--merchants", default=os.path.join(HERE, "merchants.json"))
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094"))
    p.add_argument("--topic", default="transactions")
    p.add_argument("--duration", type=float, default=0, help="kafka mode: stop after N seconds (0 = forever)")
    p.add_argument("--start-time", default=None, help="file mode start (ISO Z); kafka mode always uses now")
    p.add_argument("--late-rate", type=float, default=0.05)
    p.add_argument("--duplicate-rate", type=float, default=0.02)
    p.add_argument("--scenario-rate", type=float, default=0.04)
    p.add_argument("--wallets", type=int, default=2000)
    p.add_argument("--gen-merchants", action="store_true", help="(re)generate merchants.json and exit")
    a = p.parse_args(argv)

    if a.gen_merchants:
        with open(a.merchants, "w", encoding="utf-8") as f:
            json.dump(generate_merchants(a.seed), f, ensure_ascii=False, indent=1)
        print(f"wrote {a.merchants} (300 merchants)")
        return 0

    if not a.mode:
        p.error("--mode is required (file|kafka)")
    cfg = Config(seed=a.seed, n_wallets=a.wallets, late_rate=a.late_rate, duplicate_rate=a.duplicate_rate,
                 scenario_rate=a.scenario_rate, rate=a.rate)
    if a.start_time:
        cfg.start_time = a.start_time
    merchants = load_merchants(a.merchants, a.seed)
    assert len(merchants) == 300, "merchants.json must contain exactly 300 rows"

    if a.mode == "file":
        events, truth = generate_events(a.n, cfg, merchants)
        with open(a.out, "w", encoding="utf-8") as f:
            for ev in events:
                f.write(json.dumps(ev) + "\n")
        with open(a.truth_out, "w", encoding="utf-8") as f:
            json.dump(truth, f, indent=1)
        print(f"wrote {len(events)} events to {a.out}; ground truth -> {a.truth_out}")
        return 0

    # ---- kafka mode (real time clock)
    from confluent_kafka import Producer
    prod = Producer({"bootstrap.servers": a.bootstrap, "linger.ms": 20, "enable.idempotence": True})
    g = Generator(cfg, merchants)
    with open(a.truth_out, "w", encoding="utf-8") as f:
        json.dump(g.ground_truth, f, indent=1)
    sent, t0 = 0, time.time()
    start = datetime.now(timezone.utc)
    try:
        for _, ev in g.stream(start, a.rate, realtime=True):
            prod.produce(a.topic, key=ev["tx_id"], value=json.dumps(ev))  # key=tx_id -> same partition per tx
            prod.poll(0)
            sent += 1
            if sent % 200 == 0:
                print(f"[producer] sent={sent} rate={sent / (time.time() - t0):.1f}/s", flush=True)
            if (a.n and a.mode == "kafka" and a.n != 50000 and sent >= a.n) or \
               (a.duration and time.time() - t0 >= a.duration):
                break
    except KeyboardInterrupt:
        pass
    finally:
        prod.flush(10)
        print(f"[producer] done, sent={sent}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
