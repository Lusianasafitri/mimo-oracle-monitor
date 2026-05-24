# MiMo Oracle Monitor

Real-time price oracle health monitoring for DeFi protocols. Built with **MiMo V2.5**.

## Features

- Tracks Chainlink and custom oracle price feeds
- Staleness detection with configurable heartbeat thresholds
- Price deviation and volatility monitoring (CV-based)
- SQLite persistence for historical analysis
- Continuous monitoring mode with configurable intervals
- Health dashboard with real-time status

## Installation

```bash
pip install -r requirements.txt
```

## Usage

```bash
# Run health check
python monitor.py

# View dashboard
python monitor.py --dashboard

# Continuous monitoring
python monitor.py --interval 30

# Custom config
python monitor.py --config feeds.json
```

## License

MIT
