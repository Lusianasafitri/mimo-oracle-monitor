#!/usr/bin/env python3
"""MiMo Oracle Monitor - Price oracle health monitoring for DeFi protocols."""

import json
import time
import logging
import sqlite3
import statistics
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple
from dataclasses import dataclass, field, asdict
from collections import defaultdict, deque

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("oracle-monitor")


@dataclass
class PriceUpdate:
    feed_name: str
    oracle_address: str
    price: float
    timestamp: int
    round_id: int = 0
    decimals: int = 8
    deviation_pct: float = 0.0
    is_stale: bool = False

    def to_dict(self) -> Dict:
        return asdict(self)


@dataclass
class OracleAlert:
    severity: str
    feed_name: str
    oracle_address: str
    message: str
    current_price: float
    expected_price: float
    timestamp: int
    details: Dict = field(default_factory=dict)


class PriceFeed:
    def __init__(self, name: str, address: str, heartbeat: int = 3600,
                 decimals: int = 8, description: str = ""):
        self.name = name
        self.address = address
        self.heartbeat = heartbeat
        self.decimals = decimals
        self.description = description
        self.prices: deque = deque(maxlen=5000)
        self.last_update: int = 0
        self.last_price: float = 0.0
        self.status: str = "unknown"
        self.alerts: List[OracleAlert] = []

    def update(self, price: float, timestamp: int, round_id: int = 0):
        if price <= 0:
            return

        deviation = 0.0
        if self.last_price > 0:
            deviation = abs(price - self.last_price) / self.last_price * 100

        update = PriceUpdate(
            feed_name=self.name, oracle_address=self.address,
            price=price, timestamp=timestamp, round_id=round_id,
            decimals=self.decimals, deviation_pct=deviation,
        )

        self.prices.append(update)
        self.last_update = timestamp
        self.last_price = price
        self.status = "healthy"

        if deviation > 10:
            alert = OracleAlert(
                severity="critical", feed_name=self.name,
                oracle_address=self.address,
                message=f"Price spike {deviation:.2f}%: ${price:,.2f}",
                current_price=price, expected_price=self.last_price,
                timestamp=timestamp, details={"deviation_pct": deviation},
            )
            self.alerts.append(alert)
            logger.warning(f"[CRITICAL] {self.name}: {alert.message}")

    def check_health(self, current_time: int) -> Tuple[str, str]:
        age = current_time - self.last_update

        if age > self.heartbeat * 3:
            self.status = "critical"
            msg = f"{self.name} STALE for {age}s (heartbeat: {self.heartbeat}s)"
            return ("critical", msg)
        elif age > self.heartbeat:
            self.status = "warning"
            msg = f"{self.name} approaching staleness: {age}s/{self.heartbeat}s"
            return ("warning", msg)

        if len(self.prices) >= 10:
            recent = [p.price for p in list(self.prices)[-20:]]
            mean = statistics.mean(recent)
            stdev = statistics.stdev(recent) if len(recent) > 1 else 0
            cv = (stdev / mean * 100) if mean > 0 else 0

            if cv > 5:
                self.status = "warning"
                return ("warning", f"{self.name} high volatility: CV={cv:.2f}%")

        self.status = "healthy"
        return ("healthy", f"{self.name} OK (last: ${self.last_price:,.2f})")

    def get_statistics(self) -> Dict:
        if not self.prices:
            return {"name": self.name, "status": "no data"}
        prices = [p.price for p in self.prices]
        return {
            "name": self.name,
            "address": self.address,
            "status": self.status,
            "latest_price": prices[-1],
            "min_price": min(prices),
            "max_price": max(prices),
            "mean_price": statistics.mean(prices),
            "stdev": statistics.stdev(prices) if len(prices) > 1 else 0,
            "total_updates": len(prices),
            "heartbeat": self.heartbeat,
            "last_update_age": int(time.time()) - self.last_update,
        }


class OracleMonitor:
    def __init__(self, db_path: str = "oracle_monitor.db"):
        self.feeds: Dict[str, PriceFeed] = {}
        self.all_alerts: List[OracleAlert] = []
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("""CREATE TABLE IF NOT EXISTS price_updates (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                feed_name TEXT NOT NULL,
                price REAL NOT NULL,
                timestamp INTEGER NOT NULL,
                round_id INTEGER DEFAULT 0,
                deviation_pct REAL DEFAULT 0
            )""")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_feed ON price_updates(feed_name)")
            conn.execute("""CREATE TABLE IF NOT EXISTS alerts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                severity TEXT NOT NULL,
                feed_name TEXT NOT NULL,
                message TEXT NOT NULL,
                price REAL,
                timestamp INTEGER NOT NULL
            )""")

    def add_feed(self, name: str, address: str, heartbeat: int = 3600,
                 decimals: int = 8, description: str = ""):
        self.feeds[name] = PriceFeed(name, address, heartbeat, decimals, description)
        logger.info(f"Added feed: {name} ({address[:10]}...) heartbeat={heartbeat}s")

    def update_feed(self, name: str, price: float, timestamp: int, round_id: int = 0):
        if name not in self.feeds:
            logger.warning(f"Unknown feed: {name}")
            return
        self.feeds[name].update(price, timestamp, round_id)
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                "INSERT INTO price_updates (feed_name, price, timestamp, round_id, deviation_pct) VALUES (?, ?, ?, ?, ?)",
                (name, price, timestamp, round_id, self.feeds[name].prices[-1].deviation_pct)
            )

    def run_health_check(self, current_time: int = None) -> List[Dict]:
        if current_time is None:
            current_time = int(time.time())
        results = []
        for name, feed in self.feeds.items():
            severity, message = feed.check_health(current_time)
            result = {"feed": name, "severity": severity, "message": message,
                      "price": feed.last_price, "status": feed.status}
            results.append(result)
            if severity in ("warning", "critical"):
                alert = OracleAlert(
                    severity=severity, feed_name=name, oracle_address=feed.address,
                    message=message, current_price=feed.last_price,
                    expected_price=0, timestamp=current_time,
                )
                self.all_alerts.append(alert)
                with sqlite3.connect(self.db_path) as conn:
                    conn.execute(
                        "INSERT INTO alerts (severity, feed_name, message, price, timestamp) VALUES (?, ?, ?, ?, ?)",
                        (severity, name, message, feed.last_price, current_time)
                    )
        return results

    def get_dashboard(self) -> Dict:
        now = int(time.time())
        healthy = sum(1 for f in self.feeds.values() if f.status == "healthy")
        warning = sum(1 for f in self.feeds.values() if f.status == "warning")
        critical = sum(1 for f in self.feeds.values() if f.status == "critical")
        return {
            "total_feeds": len(self.feeds),
            "healthy": healthy, "warning": warning, "critical": critical,
            "total_alerts": len(self.all_alerts),
            "feeds": {name: f.get_statistics() for name, f in self.feeds.items()},
            "recent_alerts": [
                {"severity": a.severity, "feed": a.feed_name, "message": a.message}
                for a in self.all_alerts[-10:]
            ],
        }

    def run_continuous(self, interval: int = 60, duration: int = 3600):
        logger.info(f"Starting continuous monitoring (interval={interval}s, duration={duration}s)")
        start = time.time()
        while time.time() - start < duration:
            results = self.run_health_check()
            issues = [r for r in results if r["severity"] != "healthy"]
            if issues:
                logger.warning(f"Health check: {len(issues)} issues found")
            else:
                logger.info(f"Health check: all {len(results)} feeds healthy")
            time.sleep(interval)


def main():
    import argparse
    parser = argparse.ArgumentParser(description="MiMo Oracle Monitor")
    parser.add_argument("--config", help="JSON config file for feeds")
    parser.add_argument("--interval", type=int, default=60, help="Check interval (seconds)")
    parser.add_argument("--dashboard", action="store_true")
    parser.add_argument("--db", default="oracle_monitor.db")
    args = parser.parse_args()

    monitor = OracleMonitor(db_path=args.db)

    default_feeds = [
        ("ETH/USD", "0x5f4eC3Df9cbd43714FE2740f5E3616155c5b8419", 3600, 8),
        ("BTC/USD", "0xF4030086522a5bEEa4988F8cA5B36dbC97BeE88c", 3600, 8),
        ("LINK/USD", "0x2c1d072e956AFFC0D435Cb7AC38EF18d24d9127c", 3600, 8),
        ("AAVE/USD", "0x547a514d5e3769680Ce22B2361c10Ea13619e8a9", 3600, 8),
        ("UNI/USD", "0x553303d460EE0afB37EdFf9bE42922D8FF63220e", 3600, 8),
    ]

    if args.config:
        with open(args.config) as f:
            feeds_config = json.load(f)
        for feed in feeds_config:
            monitor.add_feed(**feed)
    else:
        for name, addr, hb, dec in default_feeds:
            monitor.add_feed(name, addr, hb, dec)

    if args.dashboard:
        dash = monitor.get_dashboard()
        print(json.dumps(dash, indent=2))
    else:
        print(f"MiMo Oracle Monitor - Monitoring {len(monitor.feeds)} feeds")
        for name, feed in monitor.feeds.items():
            print(f"  {name}: {feed.address[:10]}... (heartbeat: {feed.heartbeat}s)")


if __name__ == "__main__":
    main()
