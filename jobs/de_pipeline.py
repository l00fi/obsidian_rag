import json
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from rag_text_processor import (
    chunk_text,
    delete_doc_ids_from_qdrant,
    ensure_collection,
    upsert_chunks_to_qdrant,
)


RAW_DOCS_GLOB = os.getenv("RAW_DOCS_GLOB", "/opt/spark/data/raw/docs/*.txt")
SPARK_APP_NAME = os.getenv("SPARK_APP_NAME", "rag-doc-ingestion")
SPARK_WAREHOUSE_DIR = os.getenv("SPARK_WAREHOUSE_DIR", "hdfs://namenode:9000/user/hive/warehouse")
SPARK_DEFAULT_FS = os.getenv("SPARK_DEFAULT_FS", "hdfs://namenode:9000")
HIVE_METASTORE_URIS = os.getenv("HIVE_METASTORE_URIS", "thrift://hive-metastore:9083")

HDFS_BRONZE_PATH = os.getenv("HDFS_BRONZE_PATH", "hdfs://namenode:9000/rag/bronze/docs")
HDFS_BRONZE_QUARANTINE_PATH = os.getenv(
    "HDFS_BRONZE_QUARANTINE_PATH",
    "hdfs://namenode:9000/rag/bronze/quarantine",
)
HDFS_SILVER_PATH = os.getenv("HDFS_SILVER_PATH", "hdfs://namenode:9000/rag/silver/chunks")
HDFS_MANIFEST_PATH = os.getenv("HDFS_MANIFEST_PATH", "hdfs://namenode:9000/rag/system/manifest")
HDFS_DOC_REGISTRY_PATH = os.getenv("HDFS_DOC_REGISTRY_PATH", "hdfs://namenode:9000/rag/system/doc_registry")
HDFS_RUN_AUDIT_PATH = os.getenv("HDFS_RUN_AUDIT_PATH", "hdfs://namenode:9000/rag/system/run_audit")
HDFS_RUN_STEPS_PATH = os.getenv("HDFS_RUN_STEPS_PATH", "hdfs://namenode:9000/rag/system/run_steps")
HDFS_DQ_PATH = os.getenv("HDFS_DQ_PATH", "hdfs://namenode:9000/rag/system/dq_metrics")
HDFS_CHECKPOINT_PATH = os.getenv("HDFS_CHECKPOINT_PATH", "hdfs://namenode:9000/rag/system/checkpoints")

DE_POLICY_CONFIG_PATH = os.getenv("DE_POLICY_CONFIG_PATH", "/opt/spark/jobs/de_policy_config.json")

DEFAULT_DE_POLICY = {
    "chunk_size": 220,
    "chunk_overlap": 40,
    "min_doc_length": 20,
    "max_doc_length": 20000,
    "qdrant_retries": 2,
}


def load_de_policy():
    policy = dict(DEFAULT_DE_POLICY)
    try:
        with open(DE_POLICY_CONFIG_PATH, "r", encoding="utf-8") as file:
            file_policy = json.load(file)
        policy.update(file_policy)
    except FileNotFoundError:
        pass
    return {
        "chunk_size": int(policy["chunk_size"]),
        "chunk_overlap": int(policy["chunk_overlap"]),
        "min_doc_length": int(policy["min_doc_length"]),
        "max_doc_length": int(policy["max_doc_length"]),
        "qdrant_retries": int(policy["qdrant_retries"]),
    }


def bootstrap_hive_tables(spark):
    spark.sql("CREATE DATABASE IF NOT EXISTS rag")

    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS rag.bronze_docs (
            doc_text STRING,
            source_path STRING,
            doc_id STRING,
            doc_signature STRING,
            run_id STRING,
            ingested_at BIGINT
        )
        STORED AS PARQUET
        LOCATION '{HDFS_BRONZE_PATH}'
        """
    )

    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS rag.bronze_quarantine_docs (
            source_path STRING,
            doc_text STRING,
            doc_id STRING,
            doc_signature STRING,
            reject_reason STRING,
            run_id STRING,
            ingested_at BIGINT
        )
        STORED AS PARQUET
        LOCATION '{HDFS_BRONZE_QUARANTINE_PATH}'
        """
    )

    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS rag.silver_chunks (
            doc_id STRING,
            source_path STRING,
            chunk_id STRING,
            chunk_text STRING,
            doc_signature STRING,
            run_id STRING,
            ingested_at BIGINT
        )
        STORED AS PARQUET
        LOCATION '{HDFS_SILVER_PATH}'
        """
    )

    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS rag.processed_doc_manifest (
            doc_signature STRING,
            doc_id STRING,
            source_path STRING,
            processed_at BIGINT,
            run_id STRING
        )
        STORED AS PARQUET
        LOCATION '{HDFS_MANIFEST_PATH}'
        """
    )

    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS rag.doc_registry (
            source_path STRING,
            doc_id STRING,
            doc_signature STRING,
            is_active BOOLEAN,
            event_type STRING,
            run_id STRING,
            changed_at BIGINT
        )
        STORED AS PARQUET
        LOCATION '{HDFS_DOC_REGISTRY_PATH}'
        """
    )

    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS rag.pipeline_run_audit (
            run_id STRING,
            started_at BIGINT,
            finished_at BIGINT,
            status STRING,
            raw_docs_seen BIGINT,
            docs_after_dq BIGINT,
            new_docs BIGINT,
            chunks_loaded BIGINT,
            error_message STRING
        )
        STORED AS PARQUET
        LOCATION '{HDFS_RUN_AUDIT_PATH}'
        """
    )

    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS rag.pipeline_run_steps (
            run_id STRING,
            step_name STRING,
            status STRING,
            started_at BIGINT,
            finished_at BIGINT,
            details STRING
        )
        STORED AS PARQUET
        LOCATION '{HDFS_RUN_STEPS_PATH}'
        """
    )

    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS rag.pipeline_dq_metrics (
            run_id STRING,
            metric_name STRING,
            metric_value BIGINT,
            measured_at BIGINT
        )
        STORED AS PARQUET
        LOCATION '{HDFS_DQ_PATH}'
        """
    )

    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS rag.pipeline_checkpoints (
            checkpoint_name STRING,
            checkpoint_value STRING,
            run_id STRING,
            updated_at BIGINT
        )
        STORED AS PARQUET
        LOCATION '{HDFS_CHECKPOINT_PATH}'
        """
    )


def build_spark():
    return (
        SparkSession.builder.appName(SPARK_APP_NAME)
        .config("spark.sql.warehouse.dir", SPARK_WAREHOUSE_DIR)
        .config("spark.hadoop.fs.defaultFS", SPARK_DEFAULT_FS)
        .config("hive.metastore.uris", HIVE_METASTORE_URIS)
        .enableHiveSupport()
        .getOrCreate()
    )


def write_run_audit(spark, payload: dict):
    schema = T.StructType(
        [
            T.StructField("run_id", T.StringType(), False),
            T.StructField("started_at", T.LongType(), False),
            T.StructField("finished_at", T.LongType(), False),
            T.StructField("status", T.StringType(), False),
            T.StructField("raw_docs_seen", T.LongType(), False),
            T.StructField("docs_after_dq", T.LongType(), False),
            T.StructField("new_docs", T.LongType(), False),
            T.StructField("chunks_loaded", T.LongType(), False),
            T.StructField("error_message", T.StringType(), True),
        ]
    )
    spark.createDataFrame([payload], schema=schema).write.mode("append").format("parquet").save(
        HDFS_RUN_AUDIT_PATH
    )


def write_run_step(spark, payload: dict):
    schema = T.StructType(
        [
            T.StructField("run_id", T.StringType(), False),
            T.StructField("step_name", T.StringType(), False),
            T.StructField("status", T.StringType(), False),
            T.StructField("started_at", T.LongType(), False),
            T.StructField("finished_at", T.LongType(), False),
            T.StructField("details", T.StringType(), True),
        ]
    )
    spark.createDataFrame([payload], schema=schema).write.mode("append").format("parquet").save(
        HDFS_RUN_STEPS_PATH
    )


def write_dq_metrics(spark, run_id: str, measured_at: int, metrics: dict):
    rows = [(run_id, name, int(value), measured_at) for name, value in metrics.items()]
    schema = T.StructType(
        [
            T.StructField("run_id", T.StringType(), False),
            T.StructField("metric_name", T.StringType(), False),
            T.StructField("metric_value", T.LongType(), False),
            T.StructField("measured_at", T.LongType(), False),
        ]
    )
    spark.createDataFrame(rows, schema=schema).write.mode("append").format("parquet").save(HDFS_DQ_PATH)


def write_checkpoint(spark, run_id: str, updated_at: int):
    schema = T.StructType(
        [
            T.StructField("checkpoint_name", T.StringType(), False),
            T.StructField("checkpoint_value", T.StringType(), False),
            T.StructField("run_id", T.StringType(), False),
            T.StructField("updated_at", T.LongType(), False),
        ]
    )
    spark.createDataFrame(
        [("last_successful_run_id", run_id, run_id, updated_at)],
        schema=schema,
    ).write.mode("append").format("parquet").save(HDFS_CHECKPOINT_PATH)


def run_step(spark, run_id: str, step_name: str, callable_fn):
    started = int(time.time())
    try:
        result = callable_fn()
        finished = int(time.time())
        write_run_step(
            spark,
            {
                "run_id": run_id,
                "step_name": step_name,
                "status": "success",
                "started_at": started,
                "finished_at": finished,
                "details": None,
            },
        )
        return result
    except Exception as exc:
        finished = int(time.time())
        write_run_step(
            spark,
            {
                "run_id": run_id,
                "step_name": step_name,
                "status": "failed",
                "started_at": started,
                "finished_at": finished,
                "details": str(exc)[:2000],
            },
        )
        raise


def run_with_retry(retries: int, callable_fn):
    attempts = retries + 1
    last_exc = None
    for attempt in range(1, attempts + 1):
        try:
            return callable_fn()
        except Exception as exc:
            last_exc = exc
            if attempt == attempts:
                raise
            time.sleep(1 + attempt)
    if last_exc:
        raise last_exc


def main():
    spark = build_spark()
    bootstrap_hive_tables(spark)
    de_policy = load_de_policy()

    started_at = int(time.time())
    run_id = f"run_{started_at}"
    ingestion_ts = started_at
    status = "success"
    error_message = None

    raw_docs_seen = 0
    docs_after_dq = 0
    new_docs = 0
    updated_docs = 0
    deleted_docs = 0
    quarantined_docs = 0
    chunks_loaded = 0

    try:
        raw_schema = T.StructType(
            [
                T.StructField("doc_text", T.StringType(), True),
                T.StructField("source_path", T.StringType(), True),
                T.StructField("doc_id", T.StringType(), True),
                T.StructField("doc_signature", T.StringType(), True),
                T.StructField("doc_length", T.IntegerType(), True),
                T.StructField("run_id", T.StringType(), True),
                T.StructField("ingested_at", T.LongType(), True),
            ]
        )

        def load_raw_documents():
            try:
                return (
                    spark.read.format("text")
                    .load(RAW_DOCS_GLOB)
                    .withColumnRenamed("value", "doc_text")
                    .withColumn("source_path", F.input_file_name())
                    .withColumn("doc_id", F.sha2(F.col("source_path"), 256))
                    .withColumn(
                        "doc_signature",
                        F.sha2(F.concat_ws("|", F.col("source_path"), F.col("doc_text")), 256),
                    )
                    .withColumn("doc_length", F.length(F.col("doc_text")))
                    .withColumn("run_id", F.lit(run_id))
                    .withColumn("ingested_at", F.lit(ingestion_ts))
                )
            except Exception:
                return spark.createDataFrame([], schema=raw_schema)

        raw_df = run_step(
            spark,
            run_id,
            "load_raw_documents",
            load_raw_documents,
        )

        raw_docs_seen = raw_df.count()

        dq_df = run_step(
            spark,
            run_id,
            "dq_filter",
            lambda: raw_df.where(
                (F.length(F.trim(F.col("doc_text"))) > 0)
                & (F.col("doc_length") >= F.lit(de_policy["min_doc_length"]))
                & (F.col("doc_length") <= F.lit(de_policy["max_doc_length"]))
            ),
        )
        docs_after_dq = dq_df.count()
        quarantined_docs = raw_docs_seen - docs_after_dq

        quarantine_df = raw_df.where(
            (F.length(F.trim(F.col("doc_text"))) == 0)
            | (F.col("doc_length") < F.lit(de_policy["min_doc_length"]))
            | (F.col("doc_length") > F.lit(de_policy["max_doc_length"]))
        ).withColumn(
            "reject_reason",
            F.when(F.length(F.trim(F.col("doc_text"))) == 0, F.lit("empty_text"))
            .when(F.col("doc_length") < F.lit(de_policy["min_doc_length"]), F.lit("too_short"))
            .otherwise(F.lit("too_long")),
        )
        if quarantined_docs > 0:
            quarantine_df.select(
                "source_path",
                "doc_text",
                "doc_id",
                "doc_signature",
                "reject_reason",
                "run_id",
                "ingested_at",
            ).write.mode("append").format("parquet").save(HDFS_BRONZE_QUARANTINE_PATH)

        active_registry_df = spark.table("rag.doc_registry")
        registry_window = Window.partitionBy("source_path").orderBy(F.col("changed_at").desc())
        latest_registry_df = (
            active_registry_df.withColumn("rn", F.row_number().over(registry_window))
            .where(F.col("rn") == 1)
            .drop("rn")
        )

        previous_active_df = latest_registry_df.where(F.col("is_active") == F.lit(True)).select(
            "source_path",
            F.col("doc_id").alias("prev_doc_id"),
            F.col("doc_signature").alias("prev_doc_signature"),
        )

        seen_signatures_df = spark.table("rag.processed_doc_manifest").select("doc_signature").distinct()
        new_docs_df = dq_df.join(seen_signatures_df, on="doc_signature", how="left_anti")
        new_docs = new_docs_df.count()

        changed_docs_df = dq_df.alias("curr").join(
            previous_active_df.alias("prev"),
            on="source_path",
            how="inner",
        ).where(F.col("curr.doc_signature") != F.col("prev.prev_doc_signature"))
        updated_docs = changed_docs_df.select("source_path").distinct().count()

        deleted_docs_df = previous_active_df.join(
            dq_df.select("source_path").distinct(),
            on="source_path",
            how="left_anti",
        )
        deleted_docs = deleted_docs_df.count()

        update_registry_df = dq_df.select(
            "source_path",
            "doc_id",
            "doc_signature",
            F.lit(True).alias("is_active"),
            F.lit("upsert").alias("event_type"),
            "run_id",
            F.lit(ingestion_ts).alias("changed_at"),
        )

        delete_registry_df = deleted_docs_df.select(
            "source_path",
            F.col("prev_doc_id").alias("doc_id"),
            F.col("prev_doc_signature").alias("doc_signature"),
            F.lit(False).alias("is_active"),
            F.lit("delete").alias("event_type"),
            F.lit(run_id).alias("run_id"),
            F.lit(ingestion_ts).alias("changed_at"),
        )

        registry_events_df = update_registry_df.unionByName(delete_registry_df)
        registry_events_df.write.mode("append").format("parquet").save(HDFS_DOC_REGISTRY_PATH)

        if new_docs > 0:
            new_docs_df.select(
                "doc_text",
                "source_path",
                "doc_id",
                "doc_signature",
                "run_id",
                "ingested_at",
            ).write.mode("append").format("parquet").save(HDFS_BRONZE_PATH)

            chunk_udf = F.udf(
                lambda x: chunk_text(
                    x,
                    de_policy["chunk_size"],
                    de_policy["chunk_overlap"],
                ),
                T.ArrayType(T.StringType()),
            )
            chunks_df = (
                new_docs_df.withColumn("chunks", chunk_udf(F.col("doc_text")))
                .withColumn("chunk_text", F.explode(F.col("chunks")))
                .withColumn(
                    "chunk_id",
                    F.sha2(
                        F.concat_ws("|", F.col("doc_signature"), F.col("chunk_text")),
                        256,
                    ),
                )
                .select(
                    "doc_id",
                    "source_path",
                    "chunk_id",
                    "chunk_text",
                    "doc_signature",
                    "run_id",
                    "ingested_at",
                )
            )

            chunks_loaded = chunks_df.count()
            chunks_df.write.mode("append").format("parquet").save(HDFS_SILVER_PATH)

            manifest_df = new_docs_df.select(
                "doc_signature",
                "doc_id",
                "source_path",
                F.lit(ingestion_ts).alias("processed_at"),
                "run_id",
            )
            manifest_df.write.mode("append").format("parquet").save(HDFS_MANIFEST_PATH)

            changed_doc_ids = [r["doc_id"] for r in changed_docs_df.select("doc_id").distinct().collect()]
            deleted_doc_ids = [r["prev_doc_id"] for r in deleted_docs_df.select("prev_doc_id").distinct().collect()]
            if changed_doc_ids or deleted_doc_ids:
                run_with_retry(
                    de_policy["qdrant_retries"],
                    lambda: delete_doc_ids_from_qdrant(changed_doc_ids + deleted_doc_ids),
                )

            rows = [r.asDict() for r in chunks_df.collect()]
            run_with_retry(de_policy["qdrant_retries"], ensure_collection)
            run_with_retry(de_policy["qdrant_retries"], lambda: upsert_chunks_to_qdrant(rows))
        elif deleted_docs > 0:
            deleted_doc_ids = [r["prev_doc_id"] for r in deleted_docs_df.select("prev_doc_id").distinct().collect()]
            run_with_retry(
                de_policy["qdrant_retries"],
                lambda: delete_doc_ids_from_qdrant(deleted_doc_ids),
            )

        write_dq_metrics(
            spark,
            run_id=run_id,
            measured_at=ingestion_ts,
            metrics={
                "raw_docs_seen": raw_docs_seen,
                "docs_after_dq": docs_after_dq,
                "quarantined_docs": quarantined_docs,
                "new_docs_detected": new_docs,
                "updated_docs_detected": updated_docs,
                "deleted_docs_detected": deleted_docs,
                "chunks_loaded": chunks_loaded,
            },
        )
        write_checkpoint(spark, run_id, int(time.time()))
    except Exception as exc:
        status = "failed"
        error_message = str(exc)[:2000]
        raise
    finally:
        finished_at = int(time.time())
        write_run_audit(
            spark,
            {
                "run_id": run_id,
                "started_at": started_at,
                "finished_at": finished_at,
                "status": status,
                "raw_docs_seen": raw_docs_seen,
                "docs_after_dq": docs_after_dq,
                "new_docs": new_docs,
                "chunks_loaded": chunks_loaded,
                "error_message": error_message,
            },
        )
        print(
            json.dumps(
                {
                    "status": status,
                    "run_id": run_id,
                    "raw_docs_seen": raw_docs_seen,
                    "docs_after_dq": docs_after_dq,
                    "new_docs": new_docs,
                    "updated_docs": updated_docs,
                    "deleted_docs": deleted_docs,
                    "quarantined_docs": quarantined_docs,
                    "chunks_loaded": chunks_loaded,
                },
                indent=2,
            )
        )
        spark.stop()


if __name__ == "__main__":
    main()
