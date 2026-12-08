import argparse
import os
import sys

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common.spark_session import get_spark_session
from pipelines.dim_mart_logic import run_dim_mart_pipeline


def main():
    parser = argparse.ArgumentParser(description="Build SCD2 dim_mart in Delta Lake")
    parser.add_argument("--prev-wm", type=int, required=True)
    parser.add_argument("--wm", type=int, required=True)
    parser.add_argument("--postfix", type=str, default="")
    parser.add_argument("--base-path", type=str, default="s3a://lakehouse-data")
    parser.add_argument("--max-date", type=str, default="2999-12-31 00:00:00")
    args = parser.parse_args()

    spark = get_spark_session(f"Build_Dim_Mart_Delta_{args.wm}")
    try:
        run_dim_mart_pipeline(
            spark=spark,
            base_path=args.base_path,
            prev_wm=args.prev_wm,
            wm=args.wm,
            postfix=args.postfix or "",
            max_date=args.max_date,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()