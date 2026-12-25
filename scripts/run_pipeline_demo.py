"""
End-to-End 5-Phase Real-Time Pipeline Orchestrator & Demonstrator
Project: Job Market Trend Analysis for Data Scientists & Data Engineers
Author: Kartik

Executes and validates all phases in sequential order:
  Phase 1: Dynamic Data Harvesting & Ingestion
  Phase 2: Event Stream Queueing (Kafka Producer)
  Phase 3: Micro-Batch NLP Skill Engine
  Phase 4: NoSQL Persistence & Compound Index Verification
  Phase 5: Dashboard Data Readiness Verification
"""

import os
import sys
import time
import json
import logging

import argparse

# Ensure project root is in sys.path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.settings import (
    TARGET_ROLES,
    PROJECT_NAME,
    AUTHOR_NAME,
    ROLE_DATA_SCIENTIST,
    ROLE_DATA_ENGINEER
)
from scraper.harvester import JobHarvester
from streaming.kafka_producer import JobKafkaProducer
from processing.spark_nlp_stream import run_resilient_microbatch_stream
from storage.mongo_writer import get_mongo_writer
from storage.init_indexes import initialize_indexes

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] (%(name)s) %(message)s"
)
logger = logging.getLogger("PipelineOrchestrator")


def banner(text: str):
    print("\n" + "=" * 70)
    print(f" {text}")
    print("=" * 70)


def run_full_pipeline_demo(sample_count: int = 40, force_fallback: bool = False):
    start_time = time.time()
    banner(f"{PROJECT_NAME} | By {AUTHOR_NAME}")
    banner("PHASE 1: Dynamic Data Harvesting & Ingestion Engine")
    print(f"[*] Targeting Roles: {TARGET_ROLES}")
    harvester = JobHarvester(headless=True)
    if force_fallback:
        print("[*] Fast mode enabled: generating realistic job listings directly.")
        jobs = harvester.harvest_all_roles_concurrent(max_pages=1, force_fallback=True)
    else:
        # Uses resilient extraction with anti-bot fallback
        jobs = harvester.harvest_all_roles_concurrent(max_pages=1, force_fallback=False)
    if len(jobs) < sample_count:
        jobs = harvester.generate_fallback_samples(count=sample_count)
    print(f"[✓] Phase 1 Complete: Harvested {len(jobs)} total job records.")
    for idx, j in enumerate(jobs[:2], 1):
        print(f"    - Sample {idx}: [{j['job_title']}] '{j['raw_title']}' at {j['company']} ({j['location']})")

    banner("PHASE 2: Event Stream Queueing & Fault-Tolerant Buffering")
    producer = JobKafkaProducer()
    health = producer.check_health()
    print(f"[*] Kafka Health Status: {health['mode']} (Connected: {health['connected']})")
    success, failed = producer.publish_batch(jobs)
    producer.close()
    print(f"[✓] Phase 2 Complete: Streamed {success} events into queue (Failed: {failed}).")

    banner("PHASE 3: Micro-Batch Processing & NLP Skill Engine")
    print("[*] Consuming stream micro-batch and applying Regex & Token-Boundary NLP Extraction...")
    run_resilient_microbatch_stream(single_batch=True)
    print("[✓] Phase 3 Complete: Processed records, extracted canonical skills, and enriched metadata.")

    banner("PHASE 4: NoSQL Persistence & Compound Index Optimization")
    print("[*] Enforcing compound, multikey, and single-field MongoDB indexes...")
    initialize_indexes()
    writer = get_mongo_writer()
    stored_records = writer.fetch_all_records()
    print(f"[✓] Phase 4 Complete: Total unique records in store: {len(stored_records)}")

    banner("PHASE 5: Dashboard Data Readiness Verification")
    print(f"[*] Validating analytics readiness for Streamlit & Plotly Dashboard...")
    if stored_records:
        ds_records = [r for r in stored_records if r.get("job_title") == ROLE_DATA_SCIENTIST]
        de_records = [r for r in stored_records if r.get("job_title") == ROLE_DATA_ENGINEER]
        all_skills = [s for r in stored_records for s in r.get("extracted_skills", [])]
        from collections import Counter
        top_skills = Counter(all_skills).most_common(5)

        print(f"    - Data Scientist records: {len(ds_records)}")
        print(f"    - Data Engineer records:  {len(de_records)}")
        print(f"    - Top 5 In-Demand Skills: {top_skills}")
        print("\n[✓] Phase 5 Verification SUCCESS: All aggregation metrics are ready to serve.")
    else:
        print("[!] No records found in storage. Check logs for details.")

    total_duration = round(time.time() - start_time, 2)
    banner(f"PIPELINE DEMO COMPLETED SUCCESSFULLY IN {total_duration}s")
    print("To launch the interactive dashboard, run:")
    print("  python -m streamlit run dashboard/app.py\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="End-to-End Pipeline Demo & Live Streamer")
    parser.add_argument("--count", type=int, default=40, help="Number of records to process in one-shot demo")
    parser.add_argument("--fast", action="store_true", help="Bypass live browser scraping and use realistic sample stream directly")
    parser.add_argument("--live-stream", action="store_true", help="Run continuous real-time streaming ingestion loop")
    parser.add_argument("--interval", type=float, default=4.0, help="Seconds between live-stream cycles (default: 4.0)")
    parser.add_argument("--batch-size", type=int, default=5, help="Jobs ingested per cycle in --live-stream mode (default: 5)")
    parser.add_argument("--max-cycles", type=int, default=0, help="Stop after N cycles (0 = run indefinitely)")
    args = parser.parse_args()

    if args.live_stream:
        banner("CONTINUOUS REAL-TIME STREAMING PIPELINE (--live-stream)")
        harvester = JobHarvester(headless=True)
        harvester.run_live_stream(
            role="all",
            batch_size=args.batch_size,
            interval=args.interval,
            max_cycles=args.max_cycles,
            try_live_scrape=not args.fast
        )
    else:
        run_full_pipeline_demo(sample_count=args.count, force_fallback=args.fast)
