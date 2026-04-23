# Project Report: Cryptocurrency Whale Transaction Tracker

## 1. Introduction
Large on-chain transfers can reveal activity from major holders, often called whales. Monitoring these transfers helps in understanding liquidity movement, concentration of activity, and exchange interactions.

## 2. Problem Statement
Given Ethereum transaction data, identify whale transactions and extract useful behavioral insights in a scalable and reproducible way.

## 3. Objectives
- Detect top-value transactions as whales
- Analyze sender, receiver, and fee behavior
- Produce clear outputs for interpretation and presentation

## 4. Dataset Description
The project uses an Ethereum transaction CSV file (`data/Eth_Txs.csv`) containing transaction-level fields such as sender, receiver, value, fee, and block number.

Note: Timestamp is not available in the dataset, so block number is treated as a proxy for time-based trend analysis.

## 5. Methodology
### Data Cleaning
- Removed non-essential column (`Age`)
- Removed duplicate transactions using `TxHash`
- Converted `Value` and `TxFee` to numeric format
- Filtered invalid rows (`Value <= 0`, `TxFee <= 0`)
- Removed null rows

### Whale Detection (99th Percentile)
- Computed approximate 99th percentile of `Value`
- Defined whale threshold as that percentile
- Selected transactions where `Value > whale_threshold`

### Analysis Techniques
- Top sender and receiver wallet ranking
- Value statistics (min, max, average)
- Whale concentration from top 5 senders
- Exchange destination detection (`Binance` in receiver field)
- High-fee transaction ranking
- Value segmentation using 33% and 66% quantiles
- Block-wise trend analysis as time approximation

## 6. Implementation
Main functions in `main.py`:
- `ensure_optional_dependencies()`: fallback install check for visualization dependencies
- `load_data()`: reads source CSV via Spark
- `clean_data()`: applies validation and cleaning transformations
- `detect_whales()`: computes threshold and filters whale transactions
- `analyze_whales()`: performs all analytical summaries
- `visualize()`: generates and saves plots in `plots/`
- `export_results()`: exports CSV and summary outputs in `outputs/`
- `parse_args()`: supports execution modes (`run`, `analyze-only`)
- `main()`: orchestrates step-by-step pipeline execution with progress logs

## 7. Results
The pipeline identifies a small high-value subset of transactions and summarizes key patterns:
- Concentration among top sender wallets
- Receiver diversity versus clustering
- Exchange-related whale transfers
- Fee intensity and value-tier distribution
- Block-wise whale activity trend

Outputs are saved for review in `plots/` and `outputs/`.

## 8. Limitations
- No timestamp column, so true time-series analysis is limited
- Dataset coverage period is limited, so findings are dataset-specific

## 9. Conclusion
This project delivers a practical PySpark-based whale tracking workflow with detection, analysis, and reporting components suitable for academic submission and viva presentation. The solution is scalable, readable, and structured for demonstration.
