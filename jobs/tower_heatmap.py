import argparse
import json
import os
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, hour, to_timestamp
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType


def write_manifest(job_name, run_id, input_path, output_path, input_count, output_count, status):
    manifest = {
        "job_name": job_name,
        "run_id": run_id,
        "execution_timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "input_path": input_path,
        "output_path": output_path,
        "input_record_count": int(input_count),
        "output_record_count": int(output_count),
        "status": status,
    }
    os.makedirs(output_path, exist_ok=True)
    with open(os.path.join(output_path, "_MANIFEST.json"), "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--output-root", required=True)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()

    output_path = f"{args.output_root}/{args.run_id}"

    schema = StructType([
        StructField("caller_id", StringType(), True),
        StructField("receiver_id", StringType(), True),
        StructField("duration_sec", IntegerType(), True),
        StructField("tower_id", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("call_type", StringType(), True),
        StructField("charge_amount", DoubleType(), True),
    ])

    spark = SparkSession.builder.appName("tower_utilization_heatmap").getOrCreate()

    try:
        df = spark.read.option("header", "false").schema(schema).csv(args.input)
        input_count = df.count()

        result_df = (
            df.withColumn("parsed_ts", to_timestamp(col("timestamp")))
            .filter(col("parsed_ts").isNotNull())
            .withColumn("hour_of_day", hour(col("parsed_ts")))
            .groupBy("tower_id", "hour_of_day")
            .agg(count("*").alias("call_count"))
            .orderBy("tower_id", "hour_of_day")
        )

        output_count = result_df.count()
        result_df.coalesce(1).write.mode("overwrite").option("header", "false").csv(output_path)

        write_manifest(
            "tower_utilization_heatmap",
            args.run_id,
            args.input,
            output_path,
            input_count,
            output_count,
            "SUCCESS",
        )
    except Exception:
        write_manifest(
            "tower_utilization_heatmap",
            args.run_id,
            args.input,
            output_path,
            0,
            0,
            "FAILURE",
        )
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
