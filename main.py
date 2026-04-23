import argparse
import importlib
import logging
import os
import subprocess
import sys


def ensure_optional_dependencies() -> None:
    """Install plotting/dataframe dependencies if they are missing."""
    required_packages = {"pandas": "pandas", "matplotlib": "matplotlib"}
    missing_packages = []

    for module_name, package_name in required_packages.items():
        try:
            importlib.import_module(module_name)
        except ImportError:
            missing_packages.append(package_name)

    if missing_packages:
        subprocess.check_call([sys.executable, "-m", "pip", "install", *missing_packages])


ensure_optional_dependencies()

import matplotlib.pyplot as plt
import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col, regexp_replace, when


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger(__name__)


def load_data(spark: SparkSession) -> DataFrame:
    """Load raw Ethereum transactions from CSV."""
    logger.info("Loading dataset from data/Eth_Txs.csv")
    return spark.read.csv("data/Eth_Txs.csv", header=True, inferSchema=True)


def clean_data(df: DataFrame) -> tuple[DataFrame, int, int]:
    """Clean transaction data and report row counts before and after cleaning."""
    total_before = df.count()
    logger.info("Total rows before cleaning: %s", total_before)

    working_df = df
    if "Age" in working_df.columns:
        working_df = working_df.drop("Age")
    else:
        logger.warning("Column 'Age' not found; skipping drop step")

    if "TxHash" in working_df.columns:
        working_df = working_df.dropDuplicates(["TxHash"])
    else:
        logger.warning("Column 'TxHash' not found; skipping duplicate removal by transaction hash")

    cleaned_df = (
        working_df
        .withColumnRenamed("[TxFee]", "TxFee")
        .withColumn(
            "Value",
            regexp_replace(regexp_replace(col("Value"), " Ether", ""), ",", "").cast("double"),
        )
        .withColumn("TxFee", col("TxFee").cast("double"))
        .filter((col("Value") > 0) & (col("TxFee") > 0))
        .dropna()
    )

    total_after = cleaned_df.count()
    logger.info("Total rows after cleaning: %s", total_after)
    return cleaned_df, total_before, total_after


def detect_whales(df: DataFrame) -> tuple[float, DataFrame]:
    """Detect whale transactions using the top 1% value threshold."""
    # 99th percentile is used so only unusually large transactions are treated as whales.
    quantiles = df.approxQuantile("Value", [0.99], 0.01)
    whale_threshold = quantiles[0] if quantiles else 0.0
    whales = df.filter(col("Value") > whale_threshold)
    logger.info("Whale threshold (99th percentile): %s", whale_threshold)
    return whale_threshold, whales


def analyze_whales(whales: DataFrame) -> dict[str, object]:
    """Run whale analytics and return artifacts used for exports/visualizations."""
    logger.info("Running whale analytics")

    total_whales = whales.count()
    top_senders = whales.groupBy("From").count().orderBy(col("count").desc())
    top_receivers = whales.groupBy("To").count().orderBy(col("count").desc())
    value_stats = whales.select(
        F.min("Value").alias("min_value"),
        F.max("Value").alias("max_value"),
        F.avg("Value").alias("avg_value"),
    )
    block_counts = whales.groupBy("Block").count().orderBy(col("count").desc())

    logger.info("Top sender wallets")
    top_senders.show(10, truncate=False)

    logger.info("Top receiver wallets")
    top_receivers.show(10, truncate=False)

    logger.info("Value statistics (min, max, avg)")
    value_stats.show(truncate=False)

    logger.info("Whale transactions per block")
    block_counts.show(10, truncate=False)

    logger.info("Counting whale transactions where receiver contains 'Binance'")
    binance_whales = whales.filter(col("To").contains("Binance"))
    binance_count = binance_whales.count()
    logger.info("Whale transactions to Binance: %s", binance_count)

    logger.info("Value vs TxFee sample for whale transactions")
    whales.select("Value", "TxFee").show(10, truncate=False)

    logger.info("Top 10 largest whale transactions by Value")
    largest_by_value = whales.orderBy(col("Value").desc())
    largest_by_value.show(10, truncate=False)

    top_5_sender_count_row = top_senders.limit(5).agg(F.sum("count").alias("top5_total")).collect()[0]
    top_5_sender_count = top_5_sender_count_row["top5_total"] or 0
    top_5_sender_percent = (top_5_sender_count / total_whales * 100.0) if total_whales else 0.0
    logger.info(
        "Top 5 sender concentration: %.2f%% of whale transactions",
        top_5_sender_percent,
    )

    unique_receivers = whales.select("To").distinct().count()
    receiver_coverage_ratio = (unique_receivers / total_whales) if total_whales else 0.0
    receiver_cluster_note = (
        "few wallets (clustered)" if receiver_coverage_ratio < 0.2 else "many wallets (distributed)"
    )
    logger.info("Unique whale receivers: %s", unique_receivers)
    logger.info("Receiver clustering signal: %s", receiver_cluster_note)

    logger.info("Top 10 highest-fee whale transactions")
    high_fee_transactions = whales.orderBy(col("TxFee").desc())
    high_fee_transactions.show(10, truncate=False)

    value_q33, value_q66 = whales.approxQuantile("Value", [0.33, 0.66], 0.01)
    segmented_whales = whales.withColumn(
        "WhaleSegment",
        when(col("Value") <= value_q33, "Small Whale")
        .when(col("Value") <= value_q66, "Medium Whale")
        .otherwise("Big Whale"),
    )
    segment_distribution = segmented_whales.groupBy("WhaleSegment").count().orderBy(col("count").desc())
    logger.info("Whale value segmentation using 33%% and 66%% quantiles")
    segment_distribution.show(truncate=False)

    # Block number is used as a time proxy because the dataset has no timestamp column.
    block_trend = whales.groupBy("Block").count().orderBy(col("Block").asc())
    logger.info("Whale trend over block proxy")
    block_trend.show(10, truncate=False)

    min_max_avg = value_stats.collect()[0]
    summary_lines = [
        f"- Top 5 sender contribution: {top_5_sender_percent:.2f}%",
        f"- Unique whale receivers: {unique_receivers}",
        f"- Receiver distribution: {receiver_cluster_note}",
        f"- Binance-related whale transactions: {binance_count}",
        f"- Whale value min/max/avg: {min_max_avg['min_value']}/{min_max_avg['max_value']}/{min_max_avg['avg_value']}",
    ]

    return {
        "top_senders": top_senders,
        "block_trend": block_trend,
        "summary_lines": summary_lines,
    }


def visualize(whales: DataFrame, top_senders: DataFrame, block_trend: DataFrame) -> None:
    """Create and save project visualizations in plots/."""
    os.makedirs("plots", exist_ok=True)

    # Convert Spark DataFrames to Pandas for matplotlib plotting.
    whales_pd = whales.toPandas()
    top_senders_pd = top_senders.limit(10).toPandas()
    block_trend_pd = block_trend.toPandas().sort_values("Block")

    # Plot 1: Distribution of whale transaction values
    plt.figure(figsize=(8, 5))
    plt.hist(whales_pd["Value"], bins=30, edgecolor="black")
    plt.title("Histogram of Whale Transaction Values")
    plt.xlabel("Transaction Value")
    plt.ylabel("Frequency")
    plt.tight_layout()
    plt.savefig("plots/whale_value_distribution_histogram.png")
    plt.close()

    # Plot 2: Top sender wallets among whale transactions
    plt.figure(figsize=(10, 5))
    plt.bar(top_senders_pd["From"], top_senders_pd["count"])
    plt.title("Top 10 Sender Wallets")
    plt.xlabel("Sender Wallet")
    plt.ylabel("Transaction Count")
    plt.xticks(rotation=45, ha="right")
    plt.tight_layout()
    plt.savefig("plots/top_sender_wallets_bar_chart.png")
    plt.close()

    # Plot 3: Relationship between transaction value and fee
    plt.figure(figsize=(8, 5))
    plt.scatter(whales_pd["Value"], whales_pd["TxFee"], alpha=0.6)
    plt.title("Value vs TxFee for Whale Transactions")
    plt.xlabel("Value")
    plt.ylabel("TxFee")
    plt.tight_layout()
    plt.savefig("plots/whale_value_vs_txfee_scatter.png")
    plt.close()

    # Plot 4: Whale transaction activity over block number as time proxy
    # Block is used as proxy because timestamp is not available in the source dataset
    plt.figure(figsize=(10, 5))
    plt.plot(block_trend_pd["Block"], block_trend_pd["count"], marker="o", linewidth=1.5)
    plt.title("Whale Activity Trend by Block (Time Proxy)")
    plt.xlabel("Block")
    plt.ylabel("Whale Transaction Count")
    plt.tight_layout()
    plt.savefig("plots/whale_activity_by_block_line.png")
    plt.close()

    logger.info("Saved plots to plots/ directory")


def export_results(whales: DataFrame, top_senders: DataFrame, summary_lines: list[str]) -> None:
    """Export whale data, sender leaderboard, and summary report to outputs/."""
    os.makedirs("outputs", exist_ok=True)

    whales.toPandas().to_csv("outputs/whales.csv", index=False)
    top_senders.limit(10).toPandas().to_csv("outputs/top_senders.csv", index=False)

    with open("outputs/summary.txt", "w", encoding="utf-8") as summary_file:
        summary_file.write("Crypto Whale Tracker Summary\n")
        summary_file.write("=" * 40 + "\n")
        for line in summary_lines:
            summary_file.write(f"{line}\n")

    logger.info("Exported outputs to outputs/ directory")


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments for pipeline execution mode."""
    parser = argparse.ArgumentParser(description="Cryptocurrency whale tracker pipeline")
    parser.add_argument(
        "--mode",
        choices=["run", "analyze-only"],
        default="run",
        help="run: full pipeline with plots/exports, analyze-only: run analysis without plots/exports",
    )
    return parser.parse_args()


def main() -> None:
    """Run the whale-tracking analytics pipeline with selectable mode."""
    args = parse_args()
    spark = SparkSession.builder.appName("crypto_whale_tracker").getOrCreate()

    try:
        # 1 Load raw data
        logger.info("[STEP 1] Loading data...")
        df = load_data(spark)
        total_transactions = df.count()

        # 2 Clean and validate data, then cache cleaned output for reuse
        logger.info("[STEP 2] Cleaning data...")
        clean_df, _, cleaned_transactions = clean_data(df)
        clean_df = clean_df.cache()
        clean_df.count()
        logger.info("Cached cleaned DataFrame")

        # 3 Detect whales, then cache whale subset for repeated analytics
        logger.info("[STEP 3] Detecting whales...")
        whale_threshold, whales = detect_whales(clean_df)
        whales = whales.cache()
        whale_count = whales.count()
        logger.info("Cached whale DataFrame")

        logger.info("Updated schema after cleaning")
        clean_df.printSchema()

        # 4 Run analytics and gather reusable outputs
        logger.info("[STEP 4] Running whale analysis...")
        analysis_results = analyze_whales(whales)
        top_senders = analysis_results["top_senders"]
        block_trend = analysis_results["block_trend"]
        summary_lines = analysis_results["summary_lines"]

        if args.mode == "run":
            # 5 Generate all visual output
            logger.info("[STEP 5] Generating visualizations...")
            visualize(whales, top_senders, block_trend)

            # 6 Export results for reports and viva
            logger.info("[STEP 6] Exporting outputs...")
            export_results(whales, top_senders, summary_lines)
        else:
            logger.info("[STEP 5] Analyze-only mode selected: skipping visualization and export steps")

        # Final summary for viva
        logger.info("[STEP 7] Preparing final summary...")
        logger.info("Execution Summary")
        logger.info("- Total transactions: %s", total_transactions)
        logger.info("- Cleaned transactions: %s", cleaned_transactions)
        logger.info("- Whale threshold: %s", whale_threshold)
        logger.info("- Number of whales: %s", whale_count)
        logger.info("- Key insights:")
        for line in summary_lines:
            logger.info("%s", line)
    finally:
        spark.stop()
        logger.info("Spark session stopped")


if __name__ == "__main__":
    main()
