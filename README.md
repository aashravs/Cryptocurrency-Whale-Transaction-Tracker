# Cryptocurrency Whale Transaction Tracker

## Description
In blockchain analytics, whale transactions are unusually large transfers made by high-value wallets. These movements can signal accumulation, distribution, exchange inflow, or potential market pressure. This project builds a clean PySpark pipeline to detect and study whale transactions in Ethereum data.

## Objectives
- Detect large-value transactions (top 1%)
- Analyze sender and receiver behavior
- Identify meaningful whale activity patterns

## Tech Stack
- PySpark
- Python
- Pandas
- Matplotlib

## Dataset
- Ethereum Transaction Dataset (`data/Eth_Txs.csv`)
- Important limitation: the dataset does not include a reliable timestamp column, so `Block` is used as a time proxy.

## Features
- Whale detection using 99th percentile transaction value
- Wallet-level analysis (top senders and receivers)
- Exchange involvement check (`To` contains `Binance`)
- Whale value segmentation (Small, Medium, Big)
- Visual reporting with saved plots

## How to Run
1. Open terminal in project root.
2. Activate virtual environment.

PowerShell:
```powershell
.\venv\Scripts\Activate.ps1
```

Command Prompt:
```bat
venv\Scripts\activate.bat
```

3. Run the pipeline.

Full run:
```powershell
python main.py --mode run
```

Analysis only:
```powershell
python main.py --mode analyze-only
```

## Output
- `plots/` contains generated visualizations
- `outputs/` contains exported CSV files and summary reports
