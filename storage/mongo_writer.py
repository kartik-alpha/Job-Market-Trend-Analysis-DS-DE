"""
Phase 4: NoSQL Persistence & Query Optimization Layer
Handles fault-tolerant persistence of processed job micro-batches into MongoDB (job_market_db.job_analytics).
Supports PySpark .writeStream.foreachBatch(), deterministic upsert deduplication,
and an active SQLite WAL-mode local stream store when MongoDB server is offline.
"""

import os
import sys
import time
import json
import sqlite3
import hashlib
import logging
from typing import List, Dict, Any, Optional
from pymongo import MongoClient, UpdateOne
from pymongo.errors import PyMongoError

# Ensure project root is in sys.path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.settings import (
    MONGO_URI,
    MONGO_DB,
    MONGO_COLLECTION,
    DATA_CACHE_DIR
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] (%(name)s) %(message)s"
)
logger = logging.getLogger("MongoPersistenceEngine")

LOCAL_STORE_FILE = DATA_CACHE_DIR / "mongo_fallback_store.json"
LOCAL_SQLITE_DB = DATA_CACHE_DIR / "job_analytics.db"


class MongoWriter:
    """
    MongoDB persistence client supporting upsert deduplication, PySpark microbatches,
    and concurrent-safe SQLite WAL fallback storage for real-time local streaming.
    """

    def __init__(self, uri: Optional[str] = None, db_name: Optional[str] = None, collection_name: Optional[str] = None):
        self.uri = uri or MONGO_URI
        self.db_name = db_name or MONGO_DB
        self.collection_name = collection_name or MONGO_COLLECTION
        self.client: Optional[MongoClient] = None
        self.db = None
        self.collection = None
        self.is_connected = False

        self._init_sqlite_store()
        self._connect()

    def _connect(self) -> bool:
        """Establish MongoDB connection with short timeout to detect offline state rapidly."""
        try:
            self.client = MongoClient(self.uri, serverSelectionTimeoutMS=1500)
            self.client.admin.command("ping")
            self.db = self.client[self.db_name]
            self.collection = self.db[self.collection_name]
            self.is_connected = True
            logger.info(f"Connected to MongoDB at {self.uri} -> db: {self.db_name}, collection: {self.collection_name}")
            return True
        except Exception as e:
            self.is_connected = False
            self.client = None
            self.db = None
            self.collection = None
            logger.warning(
                f"MongoDB connection to '{self.uri}' unavailable: {e}. "
                f"Using active local SQLite stream store '{LOCAL_SQLITE_DB}'."
            )
            return False

    def ensure_connection(self) -> bool:
        """Verify live MongoDB connection or attempt lightweight reconnect."""
        if self.is_connected and self.client is not None:
            try:
                self.client.admin.command("ping")
                return True
            except Exception:
                self.is_connected = False
        return self._connect()

    def _get_sqlite_conn(self) -> sqlite3.Connection:
        """Create a SQLite connection configured with WAL mode for concurrent read/write."""
        conn = sqlite3.connect(str(LOCAL_SQLITE_DB), timeout=15.0)
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        return conn

    def _init_sqlite_store(self):
        """Initialize SQLite fallback table and migrate any existing JSON fallback records."""
        DATA_CACHE_DIR.mkdir(parents=True, exist_ok=True)
        with self._get_sqlite_conn() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS job_analytics (
                    _id TEXT PRIMARY KEY,
                    job_title TEXT NOT NULL,
                    raw_title TEXT,
                    company TEXT,
                    location TEXT,
                    job_description TEXT,
                    scraped_timestamp REAL,
                    processed_timestamp REAL,
                    extracted_skills TEXT
                )
            """)
            conn.execute("CREATE INDEX IF NOT EXISTS idx_sql_job_title ON job_analytics (job_title)")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_sql_location ON job_analytics (location)")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_sql_processed_ts ON job_analytics (processed_timestamp DESC)")

            # Migrate legacy JSON store once if SQLite is currently empty
            cur = conn.execute("SELECT COUNT(*) FROM job_analytics")
            existing_count = cur.fetchone()[0]
            if existing_count == 0 and LOCAL_STORE_FILE.exists():
                try:
                    with open(LOCAL_STORE_FILE, "r", encoding="utf-8") as f:
                        legacy_docs = json.load(f)
                    if isinstance(legacy_docs, list) and legacy_docs:
                        self._sqlite_upsert_with_conn(conn, legacy_docs)
                        logger.info(f"Migrated {len(legacy_docs)} records from JSON fallback to SQLite stream store.")
                except Exception as exc:
                    logger.warning(f"Legacy JSON migration skipped: {exc}")

    @staticmethod
    def generate_record_id(doc: Dict[str, Any]) -> str:
        """
        Generate deterministic unique ID to guarantee idempotent upserts per event.
        Includes stream_event_id or scraped_timestamp so continuous live batches
        append new job postings while exact stream replays stay deduplicated.
        """
        if doc.get("_id"):
            return str(doc["_id"])
        unique_salt = doc.get("stream_event_id") or doc.get("scraped_timestamp") or ""
        raw_key = (
            f"{doc.get('company', '')}_{doc.get('raw_title', '')}_"
            f"{doc.get('location', '')}_{unique_salt}"
        ).lower().strip()
        return hashlib.sha256(raw_key.encode("utf-8")).hexdigest()[:24]

    def _sqlite_upsert_with_conn(self, conn: sqlite3.Connection, docs: List[Dict[str, Any]]) -> int:
        """Upsert prepared documents into SQLite inside an active connection."""
        rows = []
        now_ts = time.time()
        for d in docs:
            doc_id = d.get("_id") or self.generate_record_id(d)
            skills_json = json.dumps(d.get("extracted_skills", []), ensure_ascii=False)
            rows.append((
                doc_id,
                d.get("job_title", "Data Scientist"),
                d.get("raw_title", ""),
                d.get("company", ""),
                d.get("location", ""),
                d.get("job_description", ""),
                float(d.get("scraped_timestamp", now_ts)),
                float(d.get("processed_timestamp", now_ts)),
                skills_json
            ))

        conn.executemany("""
            INSERT OR REPLACE INTO job_analytics (
                _id, job_title, raw_title, company, location,
                job_description, scraped_timestamp, processed_timestamp, extracted_skills
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, rows)
        conn.commit()
        return len(rows)

    def upsert_records(self, records: List[Dict[str, Any]]) -> Dict[str, int]:
        """
        Upsert a list of processed job dictionaries into MongoDB using bulk_write,
        or into the active SQLite WAL stream store when MongoDB is offline.
        """
        if not records:
            return {"matched": 0, "upserted": 0, "modified": 0, "total_store": self.get_record_count()}

        now_ts = time.time()
        operations = []
        prepared_docs = []

        for record in records:
            doc = dict(record)
            if "processed_timestamp" not in doc:
                doc["processed_timestamp"] = now_ts
            doc_id = self.generate_record_id(doc)
            doc["_id"] = doc_id

            operations.append(
                UpdateOne({"_id": doc_id}, {"$set": doc}, upsert=True)
            )
            prepared_docs.append(doc)

        if self.is_connected and self.collection is not None:
            try:
                result = self.collection.bulk_write(operations, ordered=False)
                total_count = self.collection.count_documents({})
                summary = {
                    "matched": result.matched_count,
                    "upserted": len(result.upserted_ids),
                    "modified": result.modified_count,
                    "total_store": total_count
                }
                logger.info(f"MongoDB Upsert complete: {summary}")
                return summary
            except PyMongoError as err:
                logger.error(f"MongoDB bulk write error: {err}. Writing to SQLite fallback.")
                inserted, updated, total_after = self._fallback_local_write(prepared_docs)
                return {
                    "matched": updated,
                    "upserted": inserted,
                    "modified": updated,
                    "total_store": total_after
                }
        else:
            inserted, updated, total_after = self._fallback_local_write(prepared_docs)
            return {
                "matched": updated,
                "upserted": inserted,
                "modified": updated,
                "total_store": total_after
            }

    def _fallback_local_write(self, records: List[Dict[str, Any]]):
        """Persist records to SQLite WAL stream store and return exact (inserted, updated, total)."""
        with self._get_sqlite_conn() as conn:
            before_total = int(conn.execute("SELECT COUNT(*) FROM job_analytics").fetchone()[0])
            written = self._sqlite_upsert_with_conn(conn, records)
            after_total = int(conn.execute("SELECT COUNT(*) FROM job_analytics").fetchone()[0])
        inserted = max(0, after_total - before_total)
        updated = max(0, written - inserted)
        logger.info(
            f"Persisted {written} records to active SQLite stream store "
            f"(+{inserted} new, {updated} updated | Total: {after_total})"
        )
        return inserted, updated, after_total

    def get_sqlite_count(self) -> int:
        """Return total records in SQLite fallback store."""
        try:
            with self._get_sqlite_conn() as conn:
                cur = conn.execute("SELECT COUNT(*) FROM job_analytics")
                return int(cur.fetchone()[0])
        except Exception:
            return 0

    def get_record_count(self) -> int:
        """Return total records in active store."""
        if self.is_connected and self.collection is not None:
            try:
                return int(self.collection.count_documents({}))
            except Exception:
                pass
        return self.get_sqlite_count()

    def fetch_all_records(self) -> List[Dict[str, Any]]:
        """Fetch all records from MongoDB or active SQLite fallback store, newest first."""
        if self.is_connected and self.collection is not None:
            try:
                return list(self.collection.find({}, {"_id": 0}).sort("processed_timestamp", -1))
            except Exception as e:
                logger.warning(f"Error reading from MongoDB: {e}. Reading SQLite fallback store.")

        return self.fetch_sqlite_records()

    def fetch_sqlite_records(self) -> List[Dict[str, Any]]:
        """Read records from SQLite WAL store ordered by processed_timestamp DESC."""
        if not LOCAL_SQLITE_DB.exists():
            return []
        try:
            with self._get_sqlite_conn() as conn:
                conn.row_factory = sqlite3.Row
                cur = conn.execute("""
                    SELECT job_title, raw_title, company, location, job_description,
                           scraped_timestamp, processed_timestamp, extracted_skills
                    FROM job_analytics
                    ORDER BY processed_timestamp DESC
                """)
                rows = []
                for r in cur.fetchall():
                    d = dict(r)
                    try:
                        d["extracted_skills"] = json.loads(d.get("extracted_skills") or "[]")
                    except Exception:
                        d["extracted_skills"] = []
                    rows.append(d)
                return rows
        except Exception as e:
            logger.error(f"Error reading SQLite store: {e}")
            return []


# Global Writer Singleton for PySpark foreachBatch worker calls
_GLOBAL_WRITER: Optional[MongoWriter] = None


def get_mongo_writer() -> MongoWriter:
    global _GLOBAL_WRITER
    if _GLOBAL_WRITER is None:
        _GLOBAL_WRITER = MongoWriter()
    return _GLOBAL_WRITER


def write_batch_to_mongo(df_or_records: Any, batch_id: Optional[int] = None):
    """
    Standard entrypoint for PySpark Structured Streaming .writeStream.foreachBatch()
    Also accepts standard Python lists of dicts.
    """
    writer = get_mongo_writer()
    logger.info(f"Processing micro-batch ID: {batch_id}")

    if hasattr(df_or_records, "collect"):
        rows = [row.asDict(recursive=True) for row in df_or_records.collect()]
        writer.upsert_records(rows)
    elif isinstance(df_or_records, list):
        writer.upsert_records(df_or_records)
    else:
        logger.warning(f"Unsupported batch object type: {type(df_or_records)}")
