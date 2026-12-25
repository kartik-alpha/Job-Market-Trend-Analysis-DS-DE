"""
Phase 1: Dynamic Data Harvesting & Ingestion Engine
Project: Job Market Trend Analysis for Data Scientists & Data Engineers
Author: Kartik

Scrapes or generates real-time job listings strictly for 'Data Scientist' and 'Data Engineer'.
Uses Selenium (headless Chrome), BeautifulSoup4, rotating User-Agents, dynamic jitter,
and ThreadPoolExecutor for concurrent multi-role ingestion with automated fallback mode.
"""

import os
import sys
import time
import json
import uuid
import random
import logging
import argparse
from typing import List, Dict, Any, Optional
from concurrent.futures import ThreadPoolExecutor, as_completed
from bs4 import BeautifulSoup

# Ensure project root is in sys.path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.settings import (
    ROLE_DATA_SCIENTIST,
    ROLE_DATA_ENGINEER,
    TARGET_ROLES,
    INDIAN_TECH_HUBS,
    SCRAPER_USER_AGENTS,
    SCRAPER_MIN_DELAY,
    SCRAPER_MAX_DELAY,
    FALLBACK_DATA_FILE
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] (%(name)s) %(message)s"
)
logger = logging.getLogger("HarvesterEngine")


# Rich realistic template records for mock/fallback mode
REALISTIC_FALLBACK_RECORDS = [
    # Data Scientist Listings
    {
        "job_title": ROLE_DATA_SCIENTIST,
        "raw_title": "Senior Data Scientist - NLP & LLM Architecture",
        "company": "Flipkart",
        "location": "Bengaluru",
        "job_description": """
        We are seeking an experienced Senior Data Scientist to spearhead our Generative AI and Search & Discovery initiatives.
        Key Responsibilities:
        - Design and scale state-of-the-art Deep Learning models using PyTorch, TensorFlow, and HuggingFace transformers.
        - Build RAG (Retrieval-Augmented Generation) pipelines, LLM fine-tuning, and prompt engineering using LangChain.
        - Implement high-throughput NLP classification and semantic entity extraction in Python.
        - Deploy distributed training on AWS SageMaker and manage model registries with MLflow and Docker.
        - Collaborate with data engineering to consume massive clickstream datasets from Apache Kafka and PySpark.
        Qualifications:
        - 4+ years hands-on experience with Python, Scikit-Learn, PyTorch, PySpark, and Statistics.
        - Experience with Git, CI/CD pipelines, Docker, and containerized microservices.
        """
    },
    {
        "job_title": ROLE_DATA_SCIENTIST,
        "raw_title": "Staff Data Scientist - Personalization & Recommendation Systems",
        "company": "Swiggy",
        "location": "Bengaluru",
        "job_description": """
        Join Swiggy's Core AI team to optimize hyper-local real-time delivery and personalized dish recommendations.
        What you'll do:
        - Develop recommendation algorithms using XGBoost, LightGBM, and Graph Neural Networks.
        - Design and analyze online A/B Testing experiments to measure user engagement and conversion uplift.
        - Leverage PySpark, Databricks, and SQL to aggregate petabyte-scale food delivery logs.
        - Implement robust Time Series forecasting models (ARIMA, Prophet) for restaurant order demand.
        - Proficiency in Python, Statistics, A/B Testing, Scikit-Learn, and AWS is required.
        """
    },
    {
        "job_title": ROLE_DATA_SCIENTIST,
        "raw_title": "Lead Machine Learning Engineer / Data Scientist",
        "company": "Amazon India",
        "location": "Hyderabad",
        "job_description": """
        Amazon Supply Chain Optimization Technologies is looking for a Lead Data Scientist.
        Required Skills:
        - Strong background in Python, C++, and SQL for high-performance ML systems.
        - Deep expertise in Deep Learning, PyTorch, Computer Vision, and Transformer architectures.
        - Scaled production deployment on AWS (EC2, S3, SageMaker) with Docker and Kubernetes.
        - Hypothesis testing, inferential statistics, and causal inference.
        - Big data processing with PySpark, Apache Kafka, and Snowflake.
        """
    },
    {
        "job_title": ROLE_DATA_SCIENTIST,
        "raw_title": "Data Scientist - Fraud Analytics & Risk Modeling",
        "company": "PhonePe",
        "location": "Bengaluru",
        "job_description": """
        PhonePe is seeking a Data Scientist to build real-time transaction fraud detection systems.
        Responsibilities:
        - Build anomaly detection and risk scoring models using Scikit-Learn, XGBoost, and TensorFlow.
        - Write complex SQL queries and manipulate streaming datasets via Apache Kafka and PySpark.
        - Apply Bayesian statistics and hypothesis testing on payments data.
        - Utilize Python, Pandas, NumPy, and Git in an agile CI/CD environment.
        """
    },
    {
        "job_title": ROLE_DATA_SCIENTIST,
        "raw_title": "Data Scientist II - Predictive Maintenance & IoT",
        "company": "Fractal Analytics",
        "location": "Mumbai",
        "job_description": """
        Looking for a Data Scientist to deliver advanced analytics for Fortune 500 manufacturing clients.
        Requirements:
        - Expertise in Python, R, Pandas, NumPy, and Scikit-Learn.
        - Experience with Time Series forecasting, regression analysis, and multivariate statistics.
        - Familiarity with cloud platforms (Azure ML, GCP) and containerization via Docker.
        - Good communication skills to present insights via Tableau or Power BI.
        """
    },
    {
        "job_title": ROLE_DATA_SCIENTIST,
        "raw_title": "AI/ML Data Scientist - Computer Vision & Edge AI",
        "company": "Walmart Global Tech",
        "location": "Gurugram",
        "job_description": """
        Walmart Global Tech is hiring a Data Scientist to work on intelligent checkout and shelf-monitoring.
        Requirements:
        - 3+ years experience with Computer Vision, OpenCV, PyTorch, and TensorFlow.
        - Proficiency in Python, C++, and Linux environments.
        - Hands-on with PySpark, Hadoop, and SQL for querying enterprise data lakes.
        - Model optimization using ONNX and deployment in Docker containers.
        """
    },
    {
        "job_title": ROLE_DATA_SCIENTIST,
        "raw_title": "Data Scientist - Quantitative Modeling & Strategy",
        "company": "Mu Sigma",
        "location": "Bengaluru",
        "job_description": """
        Solve complex decision sciences problems across retail, healthcare, and finance.
        - Strong foundation in Mathematics, Probability, Statistics, and Linear Algebra.
        - Hands-on coding in Python, R, and SQL.
        - Predictive modeling with Scikit-Learn, XGBoost, and Time Series.
        - Data storytelling and reporting with Excel and Tableau.
        """
    },
    {
        "job_title": ROLE_DATA_SCIENTIST,
        "raw_title": "Senior Data Scientist - GenAI Solutions",
        "company": "Zomato",
        "location": "Gurugram",
        "job_description": """
        Zomato is seeking a Senior Data Scientist to revolutionize customer support and menu intelligence.
        - Build end-to-end LLM applications using LangChain, RAG, and vector databases.
        - Fine-tune open-source models using HuggingFace and PyTorch.
        - Manage Big Data pipelines using PySpark, Airflow, and Apache Kafka.
        - Conduct rigorous A/B Testing to evaluate conversational AI bot efficacy.
        """
    },

    # Data Engineer Listings
    {
        "job_title": ROLE_DATA_ENGINEER,
        "raw_title": "Senior Data Engineer - Distributed Streaming & Kafka",
        "company": "Flipkart",
        "location": "Bengaluru",
        "job_description": """
        Flipkart Platform Engineering is looking for a Senior Data Engineer to build high-throughput real-time pipelines.
        Key Responsibilities:
        - Architect low-latency streaming ETL/ELT data pipelines with Apache Kafka, Apache Flink, and PySpark.
        - Build lakehouse tables using Databricks, Delta Lake, and Apache Iceberg on cloud object storage (AWS S3).
        - Write optimized SQL and Scala/Java/Python transformations for petabyte-scale data processing.
        - Orchestrate batch and streaming workflows with Apache Airflow and dbt.
        - Manage infrastructure using Terraform, Docker, Kubernetes, and CI/CD pipelines.
        """
    },
    {
        "job_title": ROLE_DATA_ENGINEER,
        "raw_title": "Staff Data Engineer - Lakehouse & Cloud Platform",
        "company": "Swiggy",
        "location": "Bengaluru",
        "job_description": """
        Join Swiggy's Data Platform team to power analytics and ML feature stores across millions of daily orders.
        Requirements:
        - 5+ years experience designing scalable ETL / ELT data pipelines using PySpark, Apache Airflow, and dbt.
        - Deep proficiency in Snowflake, Databricks, SQL, and Python.
        - Experience with CDC (Change Data Capture), Apache Kafka, and real-time ingestion.
        - Strong cloud fundamentals on AWS (S3, Redshift, EC2) with Docker, Kubernetes, and Terraform.
        - Hands-on with NoSQL stores (Cassandra, DynamoDB, Redis) and Git.
        """
    },
    {
        "job_title": ROLE_DATA_ENGINEER,
        "raw_title": "Lead Big Data Engineer - AWS & PySpark",
        "company": "Amazon India",
        "location": "Hyderabad",
        "job_description": """
        Amazon Data Infrastructure is hiring a Lead Data Engineer to modernize global supply-chain pipelines.
        Required Skills:
        - Expert knowledge of PySpark, Hadoop, Hive, Apache Iceberg, and Scala or Java.
        - Strong experience with AWS (S3, Redshift, EC2), Apache Kafka, and Snowflake data warehousing.
        - Production experience with Terraform, CI/CD, Docker, and Kubernetes orchestration.
        - Advanced SQL performance tuning, dimensional modeling, and ETL automation in Python.
        """
    },
    {
        "job_title": ROLE_DATA_ENGINEER,
        "raw_title": "Data Engineer II - Real-Time Payments Platform",
        "company": "PhonePe",
        "location": "Bengaluru",
        "job_description": """
        PhonePe is seeking a Data Engineer II to engineer ultra-reliable financial event streams.
        Responsibilities:
        - Operate high-volume Apache Kafka and Apache Flink streaming pipelines with exact-once semantics.
        - Build Spark batch jobs in Scala/Python for daily reconciliation and regulatory reporting.
        - Design schemas in PostgreSQL, MongoDB, and NoSQL databases (Redis, Cassandra).
        - Automate workflow scheduling with Apache Airflow and enforce data quality with dbt and Git.
        """
    },
    {
        "job_title": ROLE_DATA_ENGINEER,
        "raw_title": "Cloud Data Engineer - Azure Synapse & Databricks",
        "company": "TCS",
        "location": "Pune",
        "job_description": """
        Tata Consultancy Services is hiring a Cloud Data Engineer for enterprise modernization programs.
        Job Requirements:
        - Hands-on expertise with Azure Data Factory, Azure Synapse, Databricks, and PySpark.
        - Strong SQL, Python, and ETL/ELT pipeline design skills.
        - Experience implementing CI/CD using Azure DevOps, Git, Docker, and Terraform.
        - Familiarity with Snowflake, Delta Lake, and Power BI semantic layers.
        """
    },
    {
        "job_title": ROLE_DATA_ENGINEER,
        "raw_title": "Senior Data Engineer - Analytics Engineering & dbt",
        "company": "Meesho",
        "location": "Bengaluru",
        "job_description": """
        Meesho is hiring a Senior Data Engineer to own core commerce data models and ingestion reliability.
        What you'll need:
        - Deep experience in SQL, dbt, Snowflake, and Apache Airflow.
        - Proficiency in Python, PySpark, and cloud warehousing on GCP BigQuery or AWS Redshift.
        - Experience with CDC pipelines, Apache Kafka, and Looker/Tableau data marts.
        - Strong version control practices with Git and CI/CD automation.
        """
    },
    {
        "job_title": ROLE_DATA_ENGINEER,
        "raw_title": "Principal Data Engineer - Streaming Infrastructure",
        "company": "Razorpay",
        "location": "Bengaluru",
        "job_description": """
        Lead Razorpay's next-generation real-time merchant ledger and risk data infrastructure.
        Key Skills:
        - Expertise in Apache Kafka, Apache Flink, Apache Iceberg, and PySpark.
        - Strong systems programming in Java, Scala, or Python with high-throughput SQL stores.
        - Production deployments with Kubernetes, Helm, Docker, Terraform, and AWS.
        - Working knowledge of MongoDB, Redis (NoSQL), and observability pipelines.
        """
    },
    {
        "job_title": ROLE_DATA_ENGINEER,
        "raw_title": "Big Data Engineer - Enterprise Data Mesh",
        "company": "Infosys",
        "location": "Hyderabad",
        "job_description": """
        Infosys is seeking a Big Data Engineer to build governed data products for banking clients.
        Key Skills:
        - Advanced PySpark, Hadoop, Hive, Snowflake, and Databricks Delta Lake.
        - Pipeline orchestration with Apache Airflow, dbt, and ETL/ELT frameworks.
        - Experience with GCP BigQuery, Azure, Docker, Kubernetes, and CI/CD.
        - Strong SQL tuning, Python scripting, and schema governance.
        """
    }
]


def normalize_location(raw_location: str) -> str:
    """Normalize noisy multi-city/hybrid Naukri location strings into canonical Indian tech hubs."""
    if not raw_location:
        return random.choice(INDIAN_TECH_HUBS)
    loc_lower = raw_location.lower()
    alias_map = {
        "bangalore": "Bengaluru",
        "bengaluru": "Bengaluru",
        "hyderabad": "Hyderabad",
        "gurugram": "Gurugram",
        "gurgaon": "Gurugram",
        "mumbai": "Mumbai",
        "pune": "Pune",
        "remote": "Remote",
        "wfh": "Remote",
        "noida": "Noida",
        "chennai": "Chennai"
    }
    for key, hub in alias_map.items():
        if key in loc_lower:
            return hub
    cleaned = raw_location.replace("Hybrid -", "").split(",")[0].strip()
    return cleaned if cleaned else "Remote"


class JobHarvester:
    """
    Real-Time Job Harvester for Data Scientist and Data Engineer listings.
    Supports live Selenium/BS4 scraping with anti-bot evasion and an automated fallback engine.
    """

    def __init__(self, headless: bool = True):
        self.headless = headless
        self.session_user_agent = random.choice(SCRAPER_USER_AGENTS)

    def _get_random_headers(self) -> Dict[str, str]:
        """Generate randomized HTTP headers to evade basic bot fingerprinting."""
        return {
            "User-Agent": random.choice(SCRAPER_USER_AGENTS),
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9",
            "DNT": "1",
            "Connection": "keep-alive",
            "Upgrade-Insecure-Requests": "1",
            "Sec-Fetch-Dest": "document",
            "Sec-Fetch-Mode": "navigate",
            "Sec-Fetch-Site": "cross-site",
            "Sec-Fetch-User": "?1"
        }

    def _init_webdriver(self):
        """Initialize Selenium Chrome WebDriver with evasion parameters."""
        try:
            from selenium import webdriver
            from selenium.webdriver.chrome.options import Options

            chrome_options = Options()
            if self.headless:
                chrome_options.add_argument("--headless=new")
            chrome_options.add_argument("--disable-gpu")
            chrome_options.add_argument("--no-sandbox")
            chrome_options.add_argument("--disable-dev-shm-usage")
            chrome_options.add_argument("--disable-extensions")
            chrome_options.add_argument("--disable-popup-blocking")
            chrome_options.add_argument("--window-size=1920,1080")
            chrome_options.add_argument("--log-level=3")
            chrome_options.add_argument(f"user-agent={self.session_user_agent}")
            chrome_options.add_argument("--disable-blink-features=AutomationControlled")
            chrome_options.add_experimental_option("excludeSwitches", ["enable-automation", "enable-logging"])
            chrome_options.add_experimental_option("useAutomationExtension", False)

            driver = webdriver.Chrome(options=chrome_options)
            driver.set_page_load_timeout(20)
            return driver
        except Exception as e:
            logger.warning(f"Selenium WebDriver initialization failed: {e}. Live browser scraping will defer to fallback engine.")
            return None

    def scrape_live_query(self, role: str, max_pages: int = 1) -> List[Dict[str, Any]]:
        """
        Scrape live jobs for a given role (Data Scientist / Data Engineer).
        Returns a list of extracted job dicts.
        """
        if role not in TARGET_ROLES:
            raise ValueError(f"Role '{role}' is not in allowed target roles: {TARGET_ROLES}")

        logger.info(f"Initiating live harvesting for role: '{role}' (max_pages={max_pages})...")
        driver = self._init_webdriver()
        scraped_jobs: List[Dict[str, Any]] = []

        if not driver:
            logger.info("WebDriver unavailable; engaging automated sample fallback.")
            return self.generate_fallback_samples(role=role, count=15)

        try:
            query_slug = role.lower().replace(" ", "-")
            for page in range(1, max_pages + 1):
                url = f"https://www.naukri.com/{query_slug}-jobs-{page}"
                logger.info(f"Navigating to {url}")
                driver.get(url)

                # Randomized sleep jitter between 1.5s and 3.5s
                delay = random.uniform(SCRAPER_MIN_DELAY, SCRAPER_MAX_DELAY)
                time.sleep(delay)

                soup = BeautifulSoup(driver.page_source, "html.parser")
                job_tuples = soup.select(".srp-jobtuple-wrapper, .cust-job-tuple, article.jobTuple")

                logger.info(f"Found {len(job_tuples)} job card elements on page {page}.")

                for card in job_tuples:
                    try:
                        title_elem = card.select_one("a.title, .job-title, .title")
                        company_elem = card.select_one("a.comp-name, .company-name, .comp-name")
                        loc_elem = card.select_one(".loc-wrap .loc, .locWdth, .location")
                        desc_elem = card.select_one(".job-desc, .row4, .job-description, .ellipsis")

                        raw_title = title_elem.get_text(strip=True) if title_elem else f"Senior {role}"
                        company = company_elem.get_text(strip=True) if company_elem else "Tech Enterprise"
                        raw_location = loc_elem.get_text(strip=True) if loc_elem else random.choice(INDIAN_TECH_HUBS)
                        location = normalize_location(raw_location)
                        desc = desc_elem.get_text(strip=True) if desc_elem else ""

                        # If brief snippet, supplement with standard role keywords
                        if len(desc) < 40:
                            desc = f"{raw_title} role at {company}. Strong experience in Python, SQL, and {role} competencies."

                        scraped_jobs.append({
                            "job_title": role,
                            "raw_title": raw_title,
                            "company": company,
                            "location": location,
                            "job_description": desc,
                            "scraped_timestamp": time.time(),
                            "stream_event_id": uuid.uuid4().hex[:12]
                        })
                    except Exception as parse_err:
                        logger.debug(f"Card parse error: {parse_err}")
                        continue

        except Exception as e:
            logger.warning(f"Error during live scraping run: {e}")
        finally:
            try:
                driver.quit()
            except Exception:
                pass

        if not scraped_jobs:
            logger.info(f"Live scraping returned 0 items (e.g. anti-bot/dynamic JS change). Activating realistic fallback generator.")
            return self.generate_fallback_samples(role=role, count=15)

        logger.info(f"Successfully harvested {len(scraped_jobs)} live listings for '{role}'.")
        return scraped_jobs

    def generate_fallback_samples(self, role: Optional[str] = None, count: int = 20, live_now: bool = False) -> List[Dict[str, Any]]:
        """
        Generate rich, diverse, realistic Data Scientist and Data Engineer listings
        with varied companies, tech hubs, and tech stacks for offline testing or fallback.
        """
        pool = [j for j in REALISTIC_FALLBACK_RECORDS if (role is None or j["job_title"] == role)]
        if not pool:
            pool = REALISTIC_FALLBACK_RECORDS

        extra_companies = [
            "Flipkart", "Swiggy", "Amazon India", "PhonePe", "Walmart Global Tech",
            "Fractal Analytics", "Mu Sigma", "Zomato", "Paytm", "Meesho",
            "Razorpay", "CRED", "Ola", "Myntra", "Delhivery", "Jio Platforms",
            "TCS", "Infosys", "Wipro", "Accenture AI"
        ]
        results = []
        now = time.time()
        for i in range(count):
            base = random.choice(pool).copy()
            base["company"] = random.choice(extra_companies)
            base["location"] = random.choice(INDIAN_TECH_HUBS)
            if live_now:
                base["scraped_timestamp"] = round(now + i * 0.01, 3)
                base["stream_event_id"] = uuid.uuid4().hex[:12]
            else:
                base["scraped_timestamp"] = round(now - random.uniform(10, 86400), 2)
                base["stream_event_id"] = uuid.uuid4().hex[:12]
            # Add small random variation to raw_title for diversity
            prefixes = ["Staff", "Senior", "Lead", "Principal", "Associate", "Junior"]
            if not any(base["raw_title"].startswith(p) for p in prefixes):
                base["raw_title"] = f"{random.choice(prefixes)} {base['raw_title']}"
            results.append(base)

        return results

    def harvest_all_roles_concurrent(self, max_pages: int = 1, force_fallback: bool = False) -> List[Dict[str, Any]]:
        """
        Concurrently scrape/generate listings for both 'Data Scientist' and 'Data Engineer'.
        """
        all_jobs: List[Dict[str, Any]] = []

        if force_fallback:
            logger.info("Force fallback mode requested. Generating authentic mock job stream.")
            for role in TARGET_ROLES:
                all_jobs.extend(self.generate_fallback_samples(role=role, count=18))
            return all_jobs

        with ThreadPoolExecutor(max_workers=2) as executor:
            future_to_role = {
                executor.submit(self.scrape_live_query, role, max_pages): role
                for role in TARGET_ROLES
            }
            for future in as_completed(future_to_role):
                role = future_to_role[future]
                try:
                    jobs = future.result()
                    all_jobs.extend(jobs)
                except Exception as exc:
                    logger.error(f"Role {role} generated an exception: {exc}")
                    all_jobs.extend(self.generate_fallback_samples(role=role, count=15))

        logger.info(f"Total harvested records across all target roles: {len(all_jobs)}")
        return all_jobs

    def run_live_stream(
        self,
        role: str = "all",
        batch_size: int = 5,
        interval: float = 4.0,
        max_cycles: int = 0,
        try_live_scrape: bool = False
    ):
        """
        Continuous real-time streaming loop (every 3-5s).
        Harvests or generates fresh Data Scientist & Data Engineer listings,
        extracts skills using config/skill_dictionary.json, publishes to Kafka (if online),
        and writes directly to MongoDB / active SQLite local stream store.
        """
        from processing.nlp_extractor import get_skill_extractor
        from storage.mongo_writer import get_mongo_writer
        from streaming.kafka_producer import JobKafkaProducer

        extractor = get_skill_extractor()
        writer = get_mongo_writer()
        producer = JobKafkaProducer(enable_fallback_queue=False)

        logger.info(
            f"Starting continuous live stream | role={role} | batch_size={batch_size} "
            f"| interval={interval}s | storage={'MongoDB Live' if writer.is_connected else 'SQLite Active Stream'}"
        )

        cycle = 0
        try:
            while True:
                cycle += 1
                try:
                    batch: List[Dict[str, Any]] = []

                    # Attempt live Selenium scrape periodically if requested, with guaranteed fallback
                    if try_live_scrape and cycle % 5 == 1:
                        try:
                            if role == "all":
                                scraped = self.harvest_all_roles_concurrent(max_pages=1, force_fallback=False)
                            else:
                                scraped = self.scrape_live_query(role=role, max_pages=1)
                            if scraped:
                                batch = random.sample(scraped, k=min(batch_size, len(scraped)))
                                for item in batch:
                                    item["stream_event_id"] = uuid.uuid4().hex[:12]
                                    item["scraped_timestamp"] = round(time.time(), 3)
                        except Exception as exc:
                            logger.warning(f"Live scrape cycle fallback triggered: {exc}")

                    if not batch:
                        if role == "all":
                            ds_count = max(1, batch_size // 2)
                            de_count = max(1, batch_size - ds_count)
                            batch.extend(self.generate_fallback_samples(role=ROLE_DATA_SCIENTIST, count=ds_count, live_now=True))
                            batch.extend(self.generate_fallback_samples(role=ROLE_DATA_ENGINEER, count=de_count, live_now=True))
                        else:
                            batch = self.generate_fallback_samples(role=role, count=batch_size, live_now=True)

                    # Publish raw events to Kafka if broker is alive
                    if producer.is_connected:
                        producer.publish_batch(batch)

                    # Normalize, extract NLP skills, and enrich metadata
                    now_ts = time.time()
                    enriched_batch = []
                    for job in batch:
                        desc = job.get("job_description", "")
                        skills = extractor.extract_skills(desc)
                        enriched_batch.append({
                            "job_title": job.get("job_title", ROLE_DATA_SCIENTIST),
                            "raw_title": job.get("raw_title", "Data Professional"),
                            "company": job.get("company", "Tech Enterprise"),
                            "location": job.get("location", "Bengaluru"),
                            "job_description": desc,
                            "scraped_timestamp": job.get("scraped_timestamp", now_ts),
                            "processed_timestamp": now_ts,
                            "stream_event_id": job.get("stream_event_id", uuid.uuid4().hex[:12]),
                            "extracted_skills": skills
                        })

                    # Periodically check if MongoDB came online (every 10 cycles)
                    if cycle % 10 == 0 and not writer.is_connected:
                        writer.ensure_connection()
                    stats = writer.upsert_records(enriched_batch)
                    inserted = stats.get("upserted", 0)
                    updated = stats.get("modified", 0)
                    total_records = stats.get("total_store", writer.get_record_count())
                    mode_str = "MongoDB Live" if writer.is_connected else "Local SQLite Stream"

                    print(
                        f"[Live Stream Cycle #{cycle}] +{inserted} inserted, {updated} updated "
                        f"({mode_str}) -> Total Jobs in Store: {total_records}",
                        flush=True
                    )
                except Exception as cycle_err:
                    logger.error(f"Transient error in live-stream cycle #{cycle}: {cycle_err}")

                if max_cycles > 0 and cycle >= max_cycles:
                    logger.info(f"Completed requested {max_cycles} live-stream cycles.")
                    break

                time.sleep(interval)
        except KeyboardInterrupt:
            logger.info("Live stream stopped cleanly by user.")
        finally:
            producer.close()


def main():
    parser = argparse.ArgumentParser(description="Phase 1: Dynamic Data Harvester for Data Roles")
    parser.add_argument("--role", type=str, choices=TARGET_ROLES + ["all"], default="all",
                        help="Target role to scrape ('Data Scientist', 'Data Engineer', or 'all')")
    parser.add_argument("--pages", type=int, default=1, help="Number of pages to scrape per role")
    parser.add_argument("--count", type=int, default=20, help="Number of fallback records to generate")
    parser.add_argument("--fallback-sample", action="store_true", help="Force realistic fallback sample generation")
    parser.add_argument("--live-stream", action="store_true", help="Run continuous real-time harvesting/streaming loop")
    parser.add_argument("--try-live-scrape", action="store_true", help="Attempt live Selenium scraping periodically inside --live-stream")
    parser.add_argument("--interval", type=float, default=4.0, help="Seconds between live-stream cycles (default: 4.0)")
    parser.add_argument("--batch-size", type=int, default=5, help="Jobs ingested per live-stream cycle (default: 5)")
    parser.add_argument("--max-cycles", type=int, default=0, help="Stop after N cycles (0 = run continuously)")
    parser.add_argument("--output", type=str, default="", help="Optional JSON file path to save scraped records")
    parser.add_argument("--kafka-publish", action="store_true", help="Directly stream harvested records to Kafka topic")
    args = parser.parse_args()

    harvester = JobHarvester(headless=True)

    if args.live_stream:
        harvester.run_live_stream(
            role=args.role,
            batch_size=args.batch_size,
            interval=args.interval,
            max_cycles=args.max_cycles,
            try_live_scrape=args.try_live_scrape
        )
        return

    if args.fallback_sample:
        if args.role == "all":
            per_role = max(1, args.count // 2)
            jobs = []
            for r in TARGET_ROLES:
                jobs.extend(harvester.generate_fallback_samples(role=r, count=per_role))
        else:
            jobs = harvester.generate_fallback_samples(role=args.role, count=args.count)
    else:
        if args.role == "all":
            jobs = harvester.harvest_all_roles_concurrent(max_pages=args.pages, force_fallback=False)
        else:
            jobs = harvester.scrape_live_query(role=args.role, max_pages=args.pages)

    print(f"\n[Harvester Summary] Extracted {len(jobs)} records.")
    for idx, j in enumerate(jobs[:3], 1):
        print(f" {idx}. [{j['job_title']}] '{j['raw_title']}' @ {j['company']} ({j['location']})")

    # Save to fallback/cache file
    output_path = args.output if args.output else str(FALLBACK_DATA_FILE)
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(jobs, f, indent=2)
    print(f"[Storage] Cached records to: {output_path}")

    # Optionally pipe to Kafka
    if args.kafka_publish:
        from streaming.kafka_producer import JobKafkaProducer
        producer = JobKafkaProducer()
        success, failed = producer.publish_batch(jobs)
        print(f"[Kafka Pipeline] Published {success} records to Kafka topic (Failed: {failed}).")


if __name__ == "__main__":
    main()
