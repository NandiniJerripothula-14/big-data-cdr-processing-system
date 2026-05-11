import argparse
import json
import math
import os
from datetime import datetime, timezone

from pyspark.sql import SparkSession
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
    parser.add_argument("--num-partitions", type=int, default=32)
    args = parser.parse_args()

    output_path = f"{args.output_root}/{args.run_id}"

    input_schema = StructType([
        StructField("caller_id", StringType(), True),
        StructField("receiver_id", StringType(), True),
        StructField("duration_sec", IntegerType(), True),
        StructField("tower_id", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("call_type", StringType(), True),
        StructField("charge_amount", DoubleType(), True),
    ])

    output_schema = StructType([
        StructField("caller_id", StringType(), True),
        StructField("call_timestamp", StringType(), True),
        StructField("duration_sec", IntegerType(), True),
        StructField("user_mean_duration", DoubleType(), True),
        StructField("user_stddev", DoubleType(), True),
    ])

    spark = SparkSession.builder.appName("anomalous_call_detection").getOrCreate()

    def caller_partitioner(key):
        return hash(key) & 0x7FFFFFFF

    def find_anomalies(item):
        caller_id, values_iter = item
        values = list(values_iter)
        if len(values) < 2:
            return []

        durations = [v[1] for v in values]
        mean_val = sum(durations) / len(durations)
        variance = sum((d - mean_val) ** 2 for d in durations) / len(durations)
        stddev_val = math.sqrt(variance)

        if stddev_val == 0:
            return []

        rows = []
        threshold = 3 * stddev_val
        for call_ts, duration in values:
            if abs(duration - mean_val) > threshold:
                rows.append((caller_id, call_ts, int(duration), float(mean_val), float(stddev_val)))
        return rows

    try:
        df = spark.read.option("header", "false").schema(input_schema).csv(args.input)
        input_count = df.count()

        keyed = df.select("caller_id", "timestamp", "duration_sec").rdd.map(
            lambda row: (row["caller_id"], (row["timestamp"], int(row["duration_sec"])))
        )

        partitioned = keyed.partitionBy(args.num_partitions, caller_partitioner)
        grouped = partitioned.groupByKey(args.num_partitions)
        anomalies_rdd = grouped.flatMap(find_anomalies)

        output_count = anomalies_rdd.count()
        if output_count == 0:
            result_df = spark.createDataFrame([], output_schema)
        else:
            result_df = spark.createDataFrame(anomalies_rdd, output_schema)

        result_df.coalesce(1).write.mode("overwrite").option("header", "false").csv(output_path)

        write_manifest(
            "anomalous_call_detection",
            args.run_id,
            args.input,
            output_path,
            input_count,
            output_count,
            "SUCCESS",
        )
    except Exception:
        write_manifest(
            "anomalous_call_detection",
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
