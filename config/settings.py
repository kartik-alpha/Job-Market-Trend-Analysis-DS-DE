"""
System Settings and Configuration for Job Market Trend Analysis for Data Scientists & Data Engineers
Author: Kartik
"""

import os
from pathlib import Path
from dotenv import load_dotenv

# Project Metadata
PROJECT_NAME = "Job Market Trend Analysis for Data Scientists & Data Engineers"
AUTHOR_NAME = "Kartik"

# Base project paths
BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

# Target Job Roles (Strictly Scoped)
ROLE_DATA_SCIENTIST = "Data Scientist"
ROLE_DATA_ENGINEER = "Data Engineer"
TARGET_ROLES = [ROLE_DATA_SCIENTIST, ROLE_DATA_ENGINEER]

# Prominent Tech Hubs in India
INDIAN_TECH_HUBS = [
    "Bengaluru",
    "Hyderabad",
    "Gurugram",
    "Mumbai",
    "Pune",
    "Remote",
    "Noida",
    "Chennai"
]

# Apache Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "naukri_jobs_stream")
KAFKA_CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "spark_nlp_consumer_group")

# MongoDB Configuration
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "job_market_db")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "job_analytics")

# Spark Configuration
SPARK_APP_NAME = os.getenv("SPARK_APP_NAME", "RealTimeJobSkillStreamEngine")
SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
SPARK_CHECKPOINT_DIR = str(BASE_DIR / "checkpoints" / "spark_nlp")

# Skill Taxonomy Path
SKILL_DICTIONARY_PATH = os.getenv(
    "SKILL_DICTIONARY_PATH",
    str(BASE_DIR / "config" / "skill_dictionary.json")
)

# Scraping & Harvester Settings
SCRAPER_USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:123.0) Gecko/20100101 Firefox/123.0",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Edge/122.0.0.0"
]

SCRAPER_MIN_DELAY = 1.5
SCRAPER_MAX_DELAY = 3.5

# Fallback & Mock Data Directory
DATA_CACHE_DIR = BASE_DIR / "data_cache"
DATA_CACHE_DIR.mkdir(exist_ok=True)
FALLBACK_DATA_FILE = DATA_CACHE_DIR / "fallback_jobs.json"
