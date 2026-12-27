Hyperliquid read-only poller + 24/7 paper fund for Android Termux
================================================================

Pure Python 3 standard library. No pip install, wallet, or private keys.
All trades are simulated. New accounts start with $1000.00 simulated balance.
The engine is permanently paper-only, including the lock through January 2, 2027.
Data, logs, and saved trade history are stored in this folder's data/ directory.

One-time prerequisite (Termux packages only):
pkg install -y python tmux

Install from Android Downloads (first use may ask for storage permission):
termux-setup-storage

mkdir -p ~/hl-paper-fund-termux && tar -xzf ~/storage/downloads/hl-paper-fund-termux.tar.gz -C ~ && bash ~/hl-paper-fund-termux/start_fund.sh

Alternative if the download is in ~/downloads:
tar -xzf ~/downloads/hl-paper-fund-termux.tar.gz -C ~ && bash ~/hl-paper-fund-termux/start_fund.sh

Start (also restarts cleanly and preserves the existing paper account):
bash ~/hl-paper-fund-termux/start_fund.sh

Status:
bash ~/hl-paper-fund-termux/status.sh

Stop:
bash ~/hl-paper-fund-termux/stop_fund.sh

View logs:
tail -f ~/hl-paper-fund-termux/data/hl_poller.log ~/hl-paper-fund-termux/data/paper_fund_engine.log

Attach to the session:
tmux attach -t hl_fund

Ctrl+b then n switches between the poller and engine windows. Ctrl+b then d detaches.
Run start and stop from a normal Termux shell, not from inside the hl_fund session.

Optional health check and repair:
python3 ~/hl-paper-fund-termux/fund_watchdog.py --check
python3 ~/hl-paper-fund-termux/fund_watchdog.py --repair

Notes:
- Start and stop affect only this project's verified processes and its own hl_fund tmux session.
- Other sessions, including a separate hl_poller session, are left untouched.
- A fresh install must observe each market live for 60 minutes before opening paper trades.
- Re-extracting this bundle keeps your existing data/ directory.
- This is a separate paper account; it does not copy or stop the fund running on another computer.
- After rebooting the phone, run the start command again.

Risk configuration:
Create data/risk_config.json to set persistent limits. Example:
{
  "max_leverage": 10.0,
  "max_risk_dollars": 0.0,
  "max_risk_pct": 3.0,
  "stop_pct": 0.003,
  "taker_fee_bps": 3.5,
  "slippage_bps": 1.0
}
max_leverage cannot exceed 10. max_risk_dollars=0 disables the dollar cap.
max_risk_pct limits the price loss to the stop as a percentage of equity.
The dollar cap includes fees and slippage. Environment variables use the
HL_FUND_ prefix (for example HL_FUND_MAX_LEVERAGE=3). Command-line flags override
environment variables, which override JSON. Restart after changing configuration.

Run tests:
cd ~/hl-paper-fund-termux && python3 -S -m unittest discover -s tests -v

Isolated historical replay:
python3 ~/hl-paper-fund-termux/paper_fund_engine.py --replay

Risk configuration:
Create data/risk_config.json to set persistent limits. Example:
{
  "max_leverage": 10.0,
  "max_risk_dollars": 0.0,
  "max_risk_pct": 3.0,
  "stop_pct": 0.003,
  "taker_fee_bps": 3.5,
  "slippage_bps": 1.0
}
max_leverage cannot exceed 10. max_risk_dollars=0 disables the dollar cap.
max_risk_pct limits the price loss to the stop as a percentage of equity.
The dollar cap includes fees and slippage. Environment variables use the
HL_FUND_ prefix (for example HL_FUND_MAX_LEVERAGE=3). Command-line flags override
environment variables, which override JSON. Restart after changing configuration.

Run tests:
cd ~/hl-paper-fund-termux && python3 -S -m unittest discover -s tests -v

Isolated historical replay:
python3 ~/hl-paper-fund-termux/paper_fund_engine.py --replay

Risk configuration:
Create data/risk_config.json to set persistent limits. Example:
{
  "max_leverage": 10.0,
  "max_risk_dollars": 0.0,
  "max_risk_pct": 3.0,
  "stop_pct": 0.003,
  "taker_fee_bps": 3.5,
  "slippage_bps": 1.0
}
max_leverage cannot exceed 10. max_risk_dollars=0 disables the dollar cap.
max_risk_pct limits the price loss to the stop as a percentage of equity.
The dollar cap includes fees and slippage. Environment variables use the
HL_FUND_ prefix (for example HL_FUND_MAX_LEVERAGE=3). Command-line flags override
environment variables, which override JSON. Restart after changing configuration.

Run tests:
cd ~/hl-paper-fund-termux && python3 -S -m unittest discover -s tests -v

Isolated historical replay:
python3 ~/hl-paper-fund-termux/paper_fund_engine.py --replay
