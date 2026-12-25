"""
Phase 2: Event Stream Queueing & Fault-Tolerant Buffering
Asynchronous Kafka Producer publishing UTF-8 JSON-serialized job payloads
to Kafka topic 'naukri_jobs_stream' with delivery callbacks, retry/backoff,
broker health checks, and graceful flush/close hooks.
"""

import os
import sys
import json
import time
import logging
import argparse
from typing import List, Dict, Any, Tuple, Optional, Callable

# Ensure project root is in sys.path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.settings import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    DATA_CACHE_DIR,
    FALLBACK_DATA_FILE
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] (%(name)s) %(message)s"
)
logger = logging.getLogger("KafkaProducerService")

QUEUE_BUFFER_FILE = DATA_CACHE_DIR / "kafka_buffer_queue.json"


class JobKafkaProducer:
    """
    Fault-tolerant, asynchronous Kafka Producer for real-time job listings.
    Supports delivery confirmation callbacks, retries, and fallback buffering.
    """

    def __init__(
        self,
        bootstrap_servers: Optional[str] = None,
        topic: Optional[str] = None,
        acks: str = "all",
        retries: int = 5,
        retry_backoff_ms: int = 500,
        enable_fallback_queue: bool = True
    ):
        self.bootstrap_servers = bootstrap_servers or KAFKA_BOOTSTRAP_SERVERS
        self.topic = topic or KAFKA_TOPIC
        self.acks = acks
        self.retries = retries
        self.retry_backoff_ms = retry_backoff_ms
        self.enable_fallback_queue = enable_fallback_queue

        self.producer = None
        self.is_connected = False
        self.successful_sends = 0
        self.failed_sends = 0

        self._initialize_producer()

    def _initialize_producer(self) -> bool:
        """Attempt connection to Apache Kafka broker."""
        try:
            from kafka import KafkaProducer

            logger.info(f"Connecting to Kafka cluster at: {self.bootstrap_servers}...")
            self.producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers.split(","),
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                acks=self.acks,
                retries=self.retries,
                retry_backoff_ms=self.retry_backoff_ms,
                request_timeout_ms=10000,
                max_block_ms=8000
            )
            self.is_connected = True
            logger.info(f"Successfully established Kafka producer session for topic '{self.topic}'.")
            return True
        except Exception as e:
            self.is_connected = False
            self.producer = None
            logger.warning(
                f"Kafka Broker connection at '{self.bootstrap_servers}' could not be established: {e}.\n"
                f"-> Operating in resilient buffering mode (events saved to local disk cache for downstream ingestion)."
            )
            return False

    def check_health(self) -> Dict[str, Any]:
        """Perform a connection health check on the broker and target topic."""
        status = {
            "broker": self.bootstrap_servers,
            "topic": self.topic,
            "connected": self.is_connected,
            "mode": "live_kafka" if self.is_connected else "disk_buffer_fallback"
        }
        if self.is_connected and self.producer:
            try:
                # bootstrap_connected check
                status["bootstrap_connected"] = bool(self.producer.bootstrap_connected())
            except Exception as e:
                status["bootstrap_connected"] = False
                status["error"] = str(e)
        return status

    def _on_delivery_success(self, record_metadata):
        """Asynchronous callback executed when broker acknowledges partition write."""
        self.successful_sends += 1
        logger.debug(
            f"Delivered message to topic={record_metadata.topic} "
            f"partition={record_metadata.partition} offset={record_metadata.offset}"
        )

    def _on_delivery_error(self, exc):
        """Asynchronous callback executed on unrecoverable publish error."""
        self.failed_sends += 1
        logger.error(f"Kafka message delivery failure: {exc}")

    def publish_job(self, job_payload: Dict[str, Any], key: Optional[str] = None) -> bool:
        """
        Publish a single job record. Uses job_title + company as key for partition locality.
        """
        if not key:
            key = f"{job_payload.get('job_title', 'unknown')}_{job_payload.get('company', 'unknown')}"

        if self.is_connected and self.producer:
            try:
                future = self.producer.send(
                    self.topic,
                    key=key,
                    value=job_payload
                )
                future.add_callback(self._on_delivery_success)
                future.add_errback(self._on_delivery_error)
                return True
            except Exception as e:
                logger.error(f"Direct Kafka send failed: {e}")
                self._fallback_buffer_record(job_payload)
                return False
        else:
            self._fallback_buffer_record(job_payload)
            return True

    def _fallback_buffer_batch(self, jobs: List[Dict[str, Any]]):
        """Persist a batch of payloads to disk buffer queue atomically when live Kafka is unavailable."""
        if not self.enable_fallback_queue or not jobs:
            return
        try:
            records = []
            if QUEUE_BUFFER_FILE.exists():
                try:
                    with open(QUEUE_BUFFER_FILE, "r", encoding="utf-8") as f:
                        records = json.load(f)
                except Exception:
                    records = []
            records.extend(jobs)
            tmp_file = QUEUE_BUFFER_FILE.with_suffix(".tmp")
            with open(tmp_file, "w", encoding="utf-8") as f:
                json.dump(records, f, indent=2)
            tmp_file.replace(QUEUE_BUFFER_FILE)
            self.successful_sends += len(jobs)
        except Exception as e:
            logger.error(f"Fallback batch buffering failed: {e}")
            self.failed_sends += len(jobs)

    def _fallback_buffer_record(self, job_payload: Dict[str, Any]):
        """Persist single payload to disk buffer queue when live Kafka is unavailable."""
        self._fallback_buffer_batch([job_payload])

    def publish_batch(self, jobs: List[Dict[str, Any]]) -> Tuple[int, int]:
        """
        Stream a batch of job payloads into Kafka with progress tracking and flush.
        """
        logger.info(f"Publishing batch of {len(jobs)} jobs to topic '{self.topic}'...")
        initial_success = self.successful_sends
        initial_failures = self.failed_sends

        if self.is_connected and self.producer:
            for job in jobs:
                self.publish_job(job)
            self.flush()
        else:
            self._fallback_buffer_batch(jobs)

        batch_success = self.successful_sends - initial_success
        batch_failed = self.failed_sends - initial_failures
        logger.info(f"Batch dispatch complete: {batch_success} succeeded, {batch_failed} failed.")
        return batch_success, batch_failed

    def flush(self, timeout: float = 5.0):
        """Ensure all buffered messages are flushed to the broker."""
        if self.is_connected and self.producer:
            try:
                self.producer.flush(timeout=timeout)
                logger.info("Kafka Producer flushed all pending queue buffers.")
            except Exception as e:
                logger.warning(f"Error flushing Kafka producer: {e}")

    def close(self):
        """Cleanly close connection and release producer resources."""
        if self.is_connected and self.producer:
            try:
                self.producer.flush()
                self.producer.close()
                logger.info("Kafka Producer connection closed cleanly.")
            except Exception as e:
                logger.warning(f"Error closing Kafka producer: {e}")


def main():
    parser = argparse.ArgumentParser(description="Phase 2: Event Stream Queueing & Kafka Producer")
    parser.add_argument("--file", type=str, default="", help="JSON file containing job listings to publish")
    parser.add_argument("--test-health", action="store_true", help="Perform health check on Kafka connection")
    parser.add_argument("--mock-feed", action="store_true", help="Generate and stream sample data")
    parser.add_argument("--count", type=int, default=20, help="Number of records to stream in mock feed")
    args = parser.parse_args()

    producer = JobKafkaProducer()

    if args.test_health:
        health = producer.check_health()
        print("\n=== Kafka Producer Health Status ===")
        for k, v in health.items():
            print(f" {k}: {v}")
        return

    jobs_to_send: List[Dict[str, Any]] = []

    if args.file and os.path.exists(args.file):
        with open(args.file, "r", encoding="utf-8") as f:
            jobs_to_send = json.load(f)
    elif args.mock_feed:
        from scraper.harvester import JobHarvester
        harvester = JobHarvester()
        jobs_to_send = harvester.generate_fallback_samples(count=args.count)
    elif FALLBACK_DATA_FILE.exists():
        with open(FALLBACK_DATA_FILE, "r", encoding="utf-8") as f:
            jobs_to_send = json.load(f)
    else:
        from scraper.harvester import JobHarvester
        harvester = JobHarvester()
        jobs_to_send = harvester.generate_fallback_samples(count=args.count)

    print(f"\n[Kafka Ingestion] Prepared {len(jobs_to_send)} records to stream into '{producer.topic}'...")
    success, failed = producer.publish_batch(jobs_to_send)
    print(f"[Done] Result: {success} successfully processed, {failed} errors.")
    producer.close()


if __name__ == "__main__":
    main()
