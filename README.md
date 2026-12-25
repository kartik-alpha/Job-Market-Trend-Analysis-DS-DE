# Job Market Trend Analysis for Data Scientists & Data Engineers

**Author:** Kartik

A complete, end-to-end distributed Big Data streaming pipeline and real-time interactive decision support dashboard, scoped exclusively to **Data Scientist** and **Data Engineer** job roles across Indian tech hubs (Bengaluru, Hyderabad, Gurugram, Mumbai, Pune, Remote, Noida, Chennai).

---

## 🏗 High-Level Architecture

```mermaid
flowchart TD
    subgraph P1["Phase 1: Data Harvesting"]
        A1["Naukri.com Live Scraper<br/>(Selenium Headless Chrome + BS4)"] -->|"Raw HTML / JSON"| A2["Parallel ThreadPoolExecutor<br/>Rotating User-Agents & Jitter"]
        A3["Fallback & Mock Generator<br/>(--fallback-sample)"] -.->|"Fallback Payload"| A2
    end

    subgraph P2["Phase 2: Distributed Message Streaming"]
        A2 -->|"UTF-8 JSON Payloads"| B1["Kafka Producer Service<br/>(localhost:9092)"]
        B1 -->|"Async Publish / Callbacks"| B2["Kafka Topic: naukri_jobs_stream"]
        B1 -.->|"Broker Offline"| B3["Resilient Local Queue Buffer"]
    end

    subgraph P3["Phase 3: Distributed Micro-Batch & NLP Engine"]
        B2 -->|"Continuous Micro-Batches"| C1["PySpark Structured Streaming<br/>readStream(kafka)"]
        B3 -->|"Micro-Batch Reader"| C2["Resilient Stream Runner"]
        C1 & C2 --> C3["Text Normalization<br/>Strip HTML & Clean Tokens"]
        C3 --> C4["Regex & Token-Boundary UDF<br/>(Preserves C++, .NET, CI/CD, Power BI, R)"]
        C4 --> C5["Deduplicated Canonical Skills<br/>+ Enriched Metadata"]
    end

    subgraph P4["Phase 4: NoSQL Persistence & Index Optimization"]
        C5 -->|"writeStream.foreachBatch()"| D1["MongoDB Persistence Layer<br/>job_market_db.job_analytics"]
        D2["Index Initializer<br/>Compound & Multikey Indexes"] -->|"Enforce Indexes"| D1
    end

    subgraph P5["Phase 5: Decision Support Analytics Dashboard"]
        D1 -->|"Aggregation Pipelines<br/>$match, $unwind, $group"| E1["Streamlit + Plotly Express App"]
        E1 --> F1["KPI Metric Cards<br/>(Total Jobs, #1 Skill, Dominant Hub, DS:DE Split)"]
        E1 --> F2["Trend Analysis Over Time<br/>(Daily Postings & Top 5 Skill Demand)"]
        E1 --> F3["Comparative Skill Analytics<br/>(Data Scientist vs Data Engineer)"]
        E1 --> F4["Skill Co-occurrence Heatmap<br/>(Python + SQL + PySpark, etc.)"]
        E1 --> F5["Geospatial Tech Hub Breakdown<br/>(Donut & Stacked Distribution)"]
        E1 --> F6["Live Ingested Job Feed & Filter"]
    end
```

---

## 📁 Repository Structure

```
.
├── docker-compose.yml          # Zookeeper, Kafka, MongoDB, Mongo-Express, Streamlit
├── Dockerfile                  # Container definition for Dashboard service
├── requirements.txt            # Python dependencies (Selenium, Kafka, PySpark, PyMongo, Streamlit, etc.)
├── README.md                   # Complete operational guide
├── .env.example                # Sample environment variables
│
├── config/
│   ├── __init__.py
│   ├── settings.py             # System settings, tech hubs, roles, and Kafka/Mongo configs
│   └── skill_dictionary.json   # Curated technical taxonomy with regex token boundaries
│
├── scraper/
│   ├── __init__.py
│   └── harvester.py            # Phase 1: Live harvesting (Selenium + BS4 + fallback engine)
│
├── streaming/
│   ├── __init__.py
│   └── kafka_producer.py       # Phase 2: Kafka Producer with delivery callbacks & retries
│
├── processing/
│   ├── __init__.py
│   ├── nlp_extractor.py        # Core NLP regex boundary extractor & text normalizer
│   └── spark_nlp_stream.py     # Phase 3: PySpark Structured Streaming + resilient microbatch engine
│
├── storage/
│   ├── __init__.py
│   ├── mongo_writer.py         # Phase 4: MongoDB foreachBatch upsert & deduplication
│   └── init_indexes.py         # Compound, multikey, and single-field index creator
│
├── dashboard/
│   ├── __init__.py
│   └── app.py                  # Phase 5: Streamlit & Plotly interactive dashboard
│
└── scripts/
    ├── __init__.py
    ├── seed_sample_data.py     # Seeds realistic Data Scientist & Data Engineer records
    └── run_pipeline_demo.py    # One-click end-to-end 5-phase validation orchestrator
```

---

## ⚡ Quick Start (One Command Verification)

You can verify the entire 5-phase pipeline in a single command without any external dependencies running:

```bash
# 1. Start the continuous real-time stream harvester (ingests 5 jobs every 4 seconds)
python scraper/harvester.py --live-stream --interval 4 --batch-size 5

# Or via the pipeline orchestrator:
python scripts/run_pipeline_demo.py --live-stream --interval 4 --batch-size 5

# 2. In a second terminal, launch the auto-refreshing Streamlit interactive dashboard
python -m streamlit run dashboard/app.py
```

The pipeline automatically handles offline Kafka/MongoDB services via its built-in resilient buffering and local cache layer!

---

## 🐳 Docker Services Orchestration

To run the complete distributed infrastructure (Kafka, Zookeeper, MongoDB, Mongo Express, and Streamlit):

```bash
# Start all infrastructure containers in the background
docker compose up -d

# Verify container health
docker compose ps
```

### Exposed Endpoints:
- **Apache Kafka Broker**: `localhost:9092`
- **Zookeeper**: `localhost:2181`
- **MongoDB Server**: `localhost:27017`
- **Mongo Express Web GUI**: [http://localhost:8081](http://localhost:8081)
- **Streamlit Analytics Dashboard**: [http://localhost:8501](http://localhost:8501)

---

## 🚀 Phase-by-Phase Execution Guide

### Phase 1: Dynamic Data Harvesting & Ingestion
Scrapes live listings or generates realistic listings for `"Data Scientist"` and `"Data Engineer"`:

```bash
# Harvest both roles concurrently (with automatic bot-evasion fallback)
python scraper/harvester.py --role all --pages 1

# Force generation of realistic fallback samples (30+ records)
python scraper/harvester.py --fallback-sample --count 30

# Scrape and directly publish into Kafka stream
python scraper/harvester.py --role all --kafka-publish
```

**JSON Payload Schema:**
```json
{
  "job_title": "Data Scientist",
  "raw_title": "Senior Data Scientist - NLP & LLM Architecture",
  "company": "Flipkart",
  "location": "Bengaluru",
  "job_description": "We are seeking a Senior Data Scientist with expertise in Python, PyTorch, PySpark...",
  "scraped_timestamp": 1774395200.0
}
```

---

### Phase 2: Event Stream Queueing (Kafka Producer)
Asynchronously publishes UTF-8 JSON records to topic `naukri_jobs_stream`:

```bash
# Check Kafka broker connectivity health
python streaming/kafka_producer.py --test-health

# Stream mock feed into Kafka topic
python streaming/kafka_producer.py --mock-feed --count 25

# Publish records from a specific JSON file
python streaming/kafka_producer.py --file data_cache/fallback_jobs.json
```

---

### Phase 3: Distributed Micro-Batch Processing & NLP Engine
Consumes continuous micro-batches, normalizes text, executes regex-safe NLP skill extraction, and outputs enriched records:

```bash
# Run Resilient Micro-Batch Stream Processor (continuous polling)
python processing/spark_nlp_stream.py --mode microbatch

# Run a single batch pass (useful for CI/CD or testing)
python processing/spark_nlp_stream.py --mode once

# Run PySpark Structured Streaming with Kafka connector (requires Spark + Java)
python processing/spark_nlp_stream.py --mode spark
```

---

### Phase 4: NoSQL Persistence & Index Optimization
Creates compound and multikey indexes on MongoDB `job_market_db.job_analytics` and verifies performance:

```bash
# Create and verify all database indexes
python storage/init_indexes.py

# Seed 120 realistic Data Scientist & Data Engineer records across 30 days (use --reset to clear old cache)
python scripts/seed_sample_data.py --count 120 --days 30 --reset
```

**Created MongoDB Indexes:**
1. `job_title` (Ascending 1)
2. `extracted_skills` (Multikey index 1)
3. `location` (Ascending 1)
4. `("job_title", 1), ("location", 1)` (Compound index for fast filtered slicing)
5. `scraped_timestamp` (Ascending 1 for time-window queries)

---

### Phase 5: Interactive Real-Time Decision Support Dashboard
Launches the responsive Streamlit + Plotly visual interface:

```bash
streamlit run dashboard/app.py
```

#### Dashboard Visual Capabilities:
1. **Real-Time KPI Metric Cards**:
   - Total Jobs Processed in micro-batches
   - #1 In-Demand Skill across current filter
   - Dominant Regional Hiring Hub
   - Role Distribution Ratio (e.g. 50% Data Scientist / 50% Data Engineer)
2. **Job Market Trend Analysis Over Time**:
   - Daily posting volume line chart comparing Data Scientists vs. Data Engineers.
   - Top 5 skill demand trend line chart over the ingested time window.
3. **Comparative Skill Analytics**:
   - Side-by-side grouped bar charts comparing skills between Data Scientist and Data Engineer.
   - **Role Skill Gap Index**: Highlights skills heavily skewed towards Data Science (e.g., PyTorch, TensorFlow, LLM/RAG, Computer Vision, Statistics) vs. Data Engineering (e.g., Apache Kafka, Apache Flink, Airflow, dbt, ETL / ELT, Terraform, Kubernetes).
4. **Skill Co-occurrence Heatmap**:
   - Frequency matrix showing multi-skill pairings (e.g. `Python + SQL + PySpark`, `Apache Kafka + Apache Flink + Databricks`, `Python + Scikit-Learn + Statistics`).
5. **Geospatial & Regional Breakdown**:
   - Donut chart and stacked bar chart showing hiring concentration across normalized Indian tech hubs (Bengaluru, Hyderabad, Gurugram, Mumbai, Pune, Remote, Noida, Chennai).
6. **Live Searchable Job Feed**:
   - Search by company, title, or skill with badge rendering and timestamp display.

---

## 🧠 Skill Taxonomy & Token-Boundary Logic

The skill dictionary (`config/skill_dictionary.json`) prevents false substring matches using custom regex boundary expressions:

| Canonical Skill | Regex Token Boundary Strategy | Avoids False Matches |
| :--- | :--- | :--- |
| **Python** | `\bpython(?:3)?\b` | Avoids non-technical matches |
| **SQL** | `\b(?:sql\|t-sql\|pl\/sql\|postgresql\|mysql)\b` | Captures major SQL dialects |
| **TensorFlow** | `\b(?:tensorflow\|tf\s?2(?:\.0)?\|keras)\b` | Prevents false match on `TF-IDF` |
| **MongoDB** | `\b(?:mongodb\|mongo\s+atlas\|documentdb)\b` | Avoids mislabeling generic `NoSQL` stores |
| **NoSQL** | `\b(?:nosql\|cassandra\|dynamodb\|redis\|couchbase)\b` | Separates Redis/Cassandra/DynamoDB from MongoDB |
| **Kubernetes** | `\b(?:kubernetes\|k8s\|helm)\b` | Separates Kubernetes orchestration from Docker |
| **ETL / ELT** | `\b(?:etl\|elt\|data\s+pipelines?\|cdc\|change\s+data\s+capture)\b` | Core Data Engineering pipeline patterns |
| **R** | `(?:\b(?:r[ -]programming\|r[ -]language\|r and python)\b\|\br\b(?=[,\s\.\/\;\)\]]\|$)(?!\s*&\s*d\b))` | Captures single-letter R while excluding `R&D` |
| **C++** | `(?:\bc\+\+(?=[\s,\.;\)/\$]\|$)\|\bcpp\b)` | Escapes `+` and enforces trailing boundary |
| **.NET** | `(?:(?<=\s)\.net(?=[\s,\.;\)/\$]\|$)\|\bdotnet\b)` | Handles leading `.` non-word character safely |
| **Power BI** | `\b(?:power\s*bi\|dax)\b` | Matches spaced or joined 'PowerBI' & DAX |
| **A/B Testing** | `\b(?:a\/b\s+testing\|ab\s+testing\|hypothesis\s+testing)\b` | Handles `/` slash boundary |
| **LLM / RAG** | `\b(?:llms?\|rag\|retrieval[ -]augmented\|langchain)\b` | Captures GenAI terminology |
| **CI/CD** | `\b(?:ci\/cd\|continuous\s+integration)\b` | Handles slash punctuation |

---

## 🛠 Configuration Reference (`config/settings.py`)

All core parameters can be overridden via environment variables or `.env`:

| Environment Variable | Default Value | Description |
| :--- | :--- | :--- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka cluster connection string |
| `KAFKA_TOPIC` | `naukri_jobs_stream` | Topic name for streaming events |
| `KAFKA_CONSUMER_GROUP` | `spark_nlp_consumer_group` | Consumer group ID |
| `MONGO_URI` | `mongodb://localhost:27017` | MongoDB connection URI |
| `MONGO_DB` | `job_market_db` | Target MongoDB database |
| `MONGO_COLLECTION` | `job_analytics` | Target MongoDB collection |
| `SPARK_MASTER` | `local[*]` | Apache Spark master URL |
