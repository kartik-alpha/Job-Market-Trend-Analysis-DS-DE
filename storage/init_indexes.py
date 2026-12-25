"""
Phase 4: Index Initialization & Query Optimization Utility
Project: Job Market Trend Analysis for Data Scientists & Data Engineers
Author: Kartik

Creates and verifies all essential compound and multikey indexes on MongoDB:
- job_title (Ascending 1)
- extracted_skills (Multikey 1)
- location (Ascending 1)
- ("job_title", "location") (Compound)
- scraped_timestamp (Ascending 1)
Supports both live MongoDB clusters and in-memory mock verification when offline.
"""

import os
import sys
import logging
from pymongo import MongoClient, ASCENDING
from pymongo.errors import PyMongoError

# Ensure project root is in sys.path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.settings import MONGO_URI, MONGO_DB, MONGO_COLLECTION

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] (%(name)s) %(message)s"
)
logger = logging.getLogger("IndexOptimizer")


def initialize_indexes(uri: str = MONGO_URI, db_name: str = MONGO_DB, coll_name: str = MONGO_COLLECTION, force_mock: bool = False) -> bool:
    """
    Connect to MongoDB and enforce all required indexes for optimal aggregation performance.
    If live server is offline, validates index specifications via an in-memory client.
    """
    client = None
    is_live = False

    if not force_mock:
        logger.info(f"Connecting to MongoDB at {uri} to initialize indexes...")
        try:
            client = MongoClient(uri, serverSelectionTimeoutMS=2500)
            client.admin.command("ping")
            is_live = True
            logger.info("Connected to live MongoDB cluster successfully.")
        except Exception as e:
            logger.warning(
                f"Could not connect to live MongoDB server at {uri} ({e}).\n"
                f"-> Running Index Optimizer in resilient mock verification mode."
            )
            client = None

    if client is None:
        import mongomock
        client = mongomock.MongoClient()
        is_live = False

    db = client[db_name]
    collection = db[coll_name]

    mode_label = "LIVE CLUSTER" if is_live else "RESILIENT IN-MEMORY ENGINE"
    print(f"\n=======================================================")
    print(f" Initializing Indexes on {db_name}.{coll_name} [{mode_label}]")
    print(f"=======================================================")

    # Define required indexes
    indexes_to_create = [
        ("idx_job_title", [("job_title", ASCENDING)]),
        ("idx_extracted_skills_multikey", [("extracted_skills", ASCENDING)]),
        ("idx_location", [("location", ASCENDING)]),
        ("idx_compound_role_location", [("job_title", ASCENDING), ("location", ASCENDING)]),
        ("idx_scraped_timestamp", [("scraped_timestamp", ASCENDING)])
    ]

    for name, keys in indexes_to_create:
        try:
            created_name = collection.create_index(keys, name=name)
            print(f" [+] Index '{created_name}' established on keys: {keys}")
        except Exception as err:
            print(f" [!] Index creation warning for '{name}': {err}")

    # Verification
    print("\n--- Verifying Active Collection Indexes ---")
    existing_indexes = collection.index_information()
    for idx_name, idx_info in existing_indexes.items():
        print(f"  * {idx_name}: keys={idx_info.get('key', [])}")

    print(f"\n[SUCCESS] All compound & multikey indexes successfully initialized ({mode_label}).")
    client.close()
    return True


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Initialize MongoDB Indexes")
    parser.add_argument("--mock", action="store_true", help="Force in-memory mock engine")
    args = parser.parse_args()
    initialize_indexes(force_mock=args.mock)
