"""
Phase 3: Distributed Micro-Batch Processing & NLP Skill Engine
PySpark Structured Streaming consumer for Kafka topic 'naukri_jobs_stream'.
Applies PySpark NLP UDF with regex token-boundary logic, deduplicates extracted skills,
and outputs enriched stream with metadata into MongoDB via .writeStream.foreachBatch().
Includes a resilient fallback microbatch streaming engine for standalone execution without a Spark cluster.
"""

import os
import sys
import time
import json
import logging
import argparse
from typing import List, Dict, Any, Optional

# Ensure project root is in sys.path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.settings import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    KAFKA_CONSUMER_GROUP,
    SPARK_APP_NAME,
    SPARK_MASTER,
    SPARK_CHECKPOINT_DIR,
    SKILL_DICTIONARY_PATH,
    DATA_CACHE_DIR,
    FALLBACK_DATA_FILE
)
from processing.nlp_extractor import get_skill_extractor, extract_skills_standalone
from storage.mongo_writer import write_batch_to_mongo, get_mongo_writer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] (%(name)s) %(message)s"
)
logger = logging.getLogger("SparkNLPStreamingEngine")

QUEUE_BUFFER_FILE = DATA_CACHE_DIR / "kafka_buffer_queue.json"


def run_pyspark_structured_streaming():
    """
    Execute Distributed PySpark Structured Streaming with Kafka source,
    NLP skill extraction UDF, and MongoDB foreachBatch writer.
    """
    logger.info("Initializing PySpark Structured Streaming Session...")
    try:
        from pyspark.sql import SparkSession
        from pyspark.sql.functions import col, from_json, udf, current_timestamp, unix_timestamp
        from pyspark.sql.types import StructType, StructField, StringType, DoubleType, ArrayType

        # Include Kafka Spark connector package
        spark = (
            SparkSession.builder
            .appName(SPARK_APP_NAME)
            .master(SPARK_MASTER)
            .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")
            .config("spark.streaming.stopGracefullyOnShutdown", "true")
            .config("spark.sql.shuffle.partitions", "4")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")
        logger.info(f"SparkSession created successfully (Version: {spark.version}).")

        # Define Schema for JSON stream messages
        job_schema = StructType([
            StructField("job_title", StringType(), True),
            StructField("raw_title", StringType(), True),
            StructField("company", StringType(), True),
            StructField("location", StringType(), True),
            StructField("job_description", StringType(), True),
            StructField("scraped_timestamp", DoubleType(), True)
        ])

        # Define & Register PySpark UDF for Skill Extraction
        extract_skills_udf = udf(
            lambda desc: extract_skills_standalone(desc) if desc else [],
            ArrayType(StringType())
        )

        logger.info(f"Connecting PySpark readStream to Kafka broker '{KAFKA_BOOTSTRAP_SERVERS}' topic '{KAFKA_TOPIC}'...")
        raw_stream_df = (
            spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets", "latest")
            .option("failOnDataLoss", "false")
            .load()
        )

        # Parse JSON and apply NLP Extraction
        parsed_df = (
            raw_stream_df
            .selectExpr("CAST(value AS STRING) AS json_str")
            .select(from_json(col("json_str"), job_schema).alias("data"))
            .select("data.*")
        )

        processed_df = (
            parsed_df
            .withColumn("extracted_skills", extract_skills_udf(col("job_description")))
            .withColumn("processed_timestamp", unix_timestamp(current_timestamp()).cast(DoubleType()))
        )

        logger.info(f"Starting Structured Streaming writeStream query to MongoDB via foreachBatch...")
        os.makedirs(SPARK_CHECKPOINT_DIR, exist_ok=True)

        query = (
            processed_df.writeStream
            .foreachBatch(write_batch_to_mongo)
            .outputMode("append")
            .option("checkpointLocation", SPARK_CHECKPOINT_DIR)
            .start()
        )

        logger.info("Structured Streaming Query is active. Awaiting new events...")
        query.awaitTermination()

    except Exception as e:
        logger.warning(
            f"PySpark Structured Streaming runtime encountered an issue ({e}).\n"
            f"Switching automatically to Resilient Micro-Batch Stream Processor."
        )
        run_resilient_microbatch_stream()


def run_resilient_microbatch_stream(single_batch: bool = False, poll_interval: float = 3.0):
    """
    High-throughput resilient stream processor.
    Consumes from Apache Kafka broker if available, or from local queue buffer file,
    executes normalization and the NLP Skill Engine, and writes deduplicated records to MongoDB.
    """
    logger.info("Running Resilient NLP Micro-Batch Stream Engine...")
    extractor = get_skill_extractor(SKILL_DICTIONARY_PATH)
    writer = get_mongo_writer()

    kafka_consumer = None
    try:
        from kafka import KafkaConsumer
        kafka_consumer = KafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
            group_id=KAFKA_CONSUMER_GROUP,
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            consumer_timeout_ms=2000
        )
        logger.info(f"Connected to Kafka topic '{KAFKA_TOPIC}' as consumer group '{KAFKA_CONSUMER_GROUP}'.")
    except Exception as e:
        logger.warning(f"Direct Kafka consumer connection to '{KAFKA_BOOTSTRAP_SERVERS}' unavailable: {e}.")
        kafka_consumer = None

    iteration = 0
    while True:
        iteration += 1
        raw_records: List[Dict[str, Any]] = []

        # 1. Try reading from Kafka
        if kafka_consumer is not None:
            try:
                msg_pack = kafka_consumer.poll(timeout_ms=2000, max_records=50)
                for topic_partition, messages in msg_pack.items():
                    for msg in messages:
                        if isinstance(msg.value, dict):
                            raw_records.append(msg.value)
            except Exception as e:
                logger.warning(f"Kafka consumer poll error: {e}")

        # 2. If no kafka messages, check fallback buffer queue file
        if not raw_records and QUEUE_BUFFER_FILE.exists():
            try:
                with open(QUEUE_BUFFER_FILE, "r", encoding="utf-8") as f:
                    buffered = json.load(f)
                if buffered:
                    raw_records.extend(buffered)
                    # Clear buffer after consumption
                    with open(QUEUE_BUFFER_FILE, "w", encoding="utf-8") as f:
                        json.dump([], f)
                    logger.info(f"Consumed {len(raw_records)} events from disk buffer queue.")
            except Exception as e:
                logger.error(f"Error reading buffer file: {e}")

        # 3. If single_batch mode and still empty, ingest from fallback data file
        if not raw_records and single_batch and FALLBACK_DATA_FILE.exists():
            try:
                with open(FALLBACK_DATA_FILE, "r", encoding="utf-8") as f:
                    raw_records = json.load(f)
                logger.info(f"Loaded {len(raw_records)} sample records from {FALLBACK_DATA_FILE}.")
            except Exception as e:
                logger.error(f"Error reading fallback samples: {e}")

        if raw_records:
            logger.info(f"[Batch #{iteration}] Ingesting {len(raw_records)} records for NLP processing...")
            processed_records = []
            now_ts = time.time()

            for record in raw_records:
                desc = record.get("job_description", "")
                skills = extractor.extract_skills(desc)

                processed = {
                    "job_title": record.get("job_title", "Data Scientist"),
                    "raw_title": record.get("raw_title", "Data Professional"),
                    "company": record.get("company", "Tech Company"),
                    "location": record.get("location", "Bengaluru"),
                    "job_description": desc,
                    "scraped_timestamp": record.get("scraped_timestamp", now_ts),
                    "processed_timestamp": now_ts,
                    "stream_event_id": record.get("stream_event_id", ""),
                    "extracted_skills": skills
                }
                processed_records.append(processed)

            # Persist via MongoDB Writer with deduplication
            stats = writer.upsert_records(processed_records)
            logger.info(f"[Batch #{iteration} Done] Stored to DB: {stats}")

        if single_batch:
            logger.info("Single batch run completed.")
            break

        time.sleep(poll_interval)


def main():
    parser = argparse.ArgumentParser(description="Phase 3: PySpark / Resilient NLP Streaming Engine")
    parser.add_argument("--mode", type=str, choices=["spark", "microbatch", "once"], default="microbatch",
                        help="Execution mode: 'spark' (PySpark Structured Streaming), 'microbatch' (continuous), 'once' (single batch run)")
    args = parser.parse_args()

    if args.mode == "spark":
        run_pyspark_structured_streaming()
    elif args.mode == "once":
        run_resilient_microbatch_stream(single_batch=True)
    else:
        run_resilient_microbatch_stream(single_batch=False)


if __name__ == "__main__":
    main()
