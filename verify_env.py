import shutil
import sys

from pyspark.sql import SparkSession


def main() -> None:
    print("Checking imports and Spark startup...")

    if shutil.which("java") is None:
        print("pyspark import: OK")
        print("SparkSession start: FAILED")
        print("Reason: Java is not installed or JAVA_HOME is not configured.")
        print("Install JDK 11+ and set JAVA_HOME, then run this script again.")
        sys.exit(1)

    spark = (
        SparkSession.builder.appName("crypto_whale_tracker_env_check")
        .master("local[*]")
        .getOrCreate()
    )

    print("pyspark import: OK")
    print("SparkSession start: OK")
    print(f"Spark version: {spark.version}")

    spark.stop()
    print("Environment verification passed.")


if __name__ == "__main__":
    main()
