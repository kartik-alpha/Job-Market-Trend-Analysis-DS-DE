"""
Seed Sample Data Script
Project: Job Market Trend Analysis for Data Scientists & Data Engineers
Author: Kartik

Generates and populates realistic Data Scientist and Data Engineer job listings
directly into MongoDB (job_market_db.job_analytics) and optionally Kafka topic.
Enables immediate local dashboard verification and end-to-end testing.
"""

import os
import sys
import time
import random
import logging
import argparse
from typing import List, Dict, Any

# Ensure project root is in sys.path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.settings import (
    ROLE_DATA_SCIENTIST,
    ROLE_DATA_ENGINEER,
    INDIAN_TECH_HUBS
)
from processing.nlp_extractor import get_skill_extractor
from storage.mongo_writer import get_mongo_writer
from storage.init_indexes import initialize_indexes

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] (%(name)s) %(message)s"
)
logger = logging.getLogger("SeedDataEngine")

COMPANIES = [
    "Flipkart", "Amazon India", "Swiggy", "Walmart Global Tech",
    "Fractal Analytics", "Mu Sigma", "PhonePe", "Zomato",
    "Tata Consultancy Services", "Infosys", "Paytm", "Meesho",
    "Razorpay", "CRED", "Ola", "Jio Platforms", "Myntra",
    "InMobi", "Delhivery", "MakeMyTrip"
]

DS_TITLE_TEMPLATES = [
    "Senior Data Scientist - NLP & LLM Architecture",
    "Staff Data Scientist - Personalization & Recommendation",
    "Lead Machine Learning Engineer / Data Scientist",
    "Data Scientist - Fraud Analytics & Risk Modeling",
    "Data Scientist II - Predictive Maintenance & IoT",
    "AI/ML Data Scientist - Computer Vision & Edge AI",
    "Data Scientist - Quantitative Modeling & Strategy",
    "Senior Data Scientist - GenAI & RAG Solutions",
    "Principal Data Scientist - Deep Learning Research",
    "Data Scientist - Forecasting & Time Series",
    "Data Scientist - Algorithmic Pricing & Revenue Management",
    "Associate Data Scientist - Marketing Science"
]

DE_TITLE_TEMPLATES = [
    "Senior Data Engineer - Distributed Streaming & Kafka",
    "Staff Data Engineer - Lakehouse & Cloud Platform",
    "Lead Big Data Engineer - AWS & PySpark",
    "Data Engineer II - Real-Time Payments Platform",
    "Cloud Data Engineer - Azure Synapse & Databricks",
    "Senior Data Engineer - Analytics Engineering & dbt",
    "Principal Data Engineer - Streaming Infrastructure",
    "Big Data Engineer - Enterprise Data Mesh",
    "Data Platform Engineer - Airflow & Snowflake",
    "ETL / ELT Data Engineer - Data Warehousing",
    "Senior Spark & Flink Data Engineer",
    "Junior Data Engineer - Python, SQL & Pipelines"
]

DS_SNIPPETS = [
    "Experience with Python, PySpark, PyTorch, TensorFlow, and Scikit-Learn for distributed training.",
    "Designing end-to-end RAG pipelines using LangChain, LLM fine-tuning, MLflow, and vector databases.",
    "Formulating online A/B Testing experimentation, hypothesis testing, and Bayesian statistics.",
    "Deploying machine learning models using Docker, CI/CD, and AWS SageMaker.",
    "Querying enterprise petabyte data lakes with SQL, Snowflake, and Apache Kafka streaming.",
    "Building computer vision models with OpenCV, PyTorch, and deep convolutional neural networks.",
    "Proficiency in Time Series demand forecasting with ARIMA and Prophet in Python.",
    "Hands-on feature engineering with Pandas, NumPy, XGBoost, and TF-IDF NLP pipelines."
]

DE_SNIPPETS = [
    "Building real-time streaming ETL/ELT data pipelines with Apache Kafka, Apache Flink, and PySpark.",
    "Designing cloud lakehouse architectures using Databricks, Delta Lake, and Apache Iceberg.",
    "Writing optimized SQL queries, dimensional models, and Scala/Java/Python transformations on Snowflake.",
    "Orchestrating production workflows with Apache Airflow, dbt, and CDC ingestion.",
    "Deploying scalable data infrastructure using Terraform, Docker, Kubernetes, and CI/CD pipelines.",
    "Managing high-throughput AWS (S3, Redshift, EC2), GCP BigQuery, or Azure Synapse platforms.",
    "Operating NoSQL datastores (Cassandra, DynamoDB, Redis) alongside MongoDB and PostgreSQL.",
    "Automating batch processing across Hadoop, Hive, Spark, and Git-backed DevOps workflows."
]


def generate_seed_records(count: int = 120, days_back: int = 30) -> List[Dict[str, Any]]:
    """Generate realistic synthetic job listings across a 30-day window for accurate trend analysis."""
    extractor = get_skill_extractor()
    records = []
    now = time.time()

    for i in range(count):
        # Balanced 50/50 role distribution
        is_ds = (i % 2 == 0)
        role = ROLE_DATA_SCIENTIST if is_ds else ROLE_DATA_ENGINEER
        title_pool = DS_TITLE_TEMPLATES if is_ds else DE_TITLE_TEMPLATES
        snippet_pool = DS_SNIPPETS if is_ds else DE_SNIPPETS

        company = random.choice(COMPANIES)
        raw_title = random.choice(title_pool)
        location = random.choice(INDIAN_TECH_HUBS)

        # Build composite rich description
        selected_snippets = random.sample(snippet_pool, k=min(4, len(snippet_pool)))
        intro = f"<div><strong>{company}</strong> is hiring for a <strong>{raw_title}</strong> in {location}.</div>"
        body = "".join(f"<p>{s}</p>" for s in selected_snippets)
        full_description = f"{intro}{body}<p>Ideal candidates have strong problem-solving skills and experience in the {role} domain.</p>"

        # Extract skills using NLP engine
        skills = extractor.extract_skills(full_description)

        # Dynamic timestamp spread across recent `days_back` days (weighted slightly toward recent days)
        day_offset = int((random.random() ** 0.85) * days_back)
        scraped_ts = round(now - day_offset * 86400 - random.uniform(60, 82000), 2)
        processed_ts = round(scraped_ts + random.uniform(5, 120), 2)

        records.append({
            "job_title": role,
            "raw_title": raw_title,
            "company": company,
            "location": location,
            "job_description": full_description,
            "scraped_timestamp": scraped_ts,
            "processed_timestamp": processed_ts,
            "extracted_skills": skills
        })

    return records


def main():
    parser = argparse.ArgumentParser(description="Seed realistic Data Scientist & Data Engineer job records")
    parser.add_argument("--count", type=int, default=120, help="Number of records to generate and persist")
    parser.add_argument("--days", type=int, default=30, help="Spread timestamps across the last N days")
    parser.add_argument("--reset", action="store_true", help="Clear existing SQLite cache before seeding")
    parser.add_argument("--kafka", action="store_true", help="Also publish records to Kafka topic")
    args = parser.parse_args()

    print(f"Generating {args.count} realistic Data Scientist and Data Engineer records across {args.days} days...")
    records = generate_seed_records(count=args.count, days_back=args.days)

    # Initialize indexes first
    print("\nEnsuring database indexes...")
    initialize_indexes()

    # Persist to MongoDB / SQLite
    writer = get_mongo_writer()
    if args.reset:
        with writer._get_sqlite_conn() as conn:
            conn.execute("DELETE FROM job_analytics")
            conn.commit()
        if writer.is_connected and writer.collection is not None:
            writer.collection.delete_many({})
        print("[Reset] Cleared existing records from active store.")

    stats = writer.upsert_records(records)
    print(f"\n[Persistence Summary] Upserted {len(records)} records into MongoDB / Local Cache: {stats}")

    # Optionally stream to Kafka
    if args.kafka:
        from streaming.kafka_producer import JobKafkaProducer
        producer = JobKafkaProducer()
        success, failed = producer.publish_batch(records)
        print(f"[Kafka Stream] Published {success} records to Kafka topic (Errors: {failed}).")

    print("\n[SUCCESS] Sample data seeding completed successfully!")


if __name__ == "__main__":
    main()
