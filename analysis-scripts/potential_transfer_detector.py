from pyspark.sql import SparkSession
import sys
from pathlib import Path


def main(trusted_root, out_dir):
    spark = (
        SparkSession.builder
        .appName("Analysis_Potential_Transfers")
        .getOrCreate()
    )

    trusted_root = Path(trusted_root)
    out_dir = Path(out_dir)

    

    # TODO: add logic for detecting potential transfers here

    spark.stop()


if __name__ == "__main__":
    TRUSTED_ROOT = "../translink-data/trusted/static"
    OUTPUT = "../translink-data/refined/potential_transfers"

    if len(sys.argv) >= 2:
        TRUSTED_ROOT = sys.argv[1]
    if len(sys.argv) >= 3:
        OUTPUT = sys.argv[2]

    main(TRUSTED_ROOT, OUTPUT)