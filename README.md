# E-commerce Data Lakehouse with Apache Airflow 3.1

A production-ready Data Lakehouse implementation using Apache Airflow 3.1, Delta Lake, MinIO (S3-compatible storage), and Apache Spark cluster for distributed processing.

![alt text](image.png)

## 🏗️ Architecture Overview

This project implements a **medallion architecture** (Bronze → Silver → Gold) with true distributed Spark processing:

```
┌─────────────────────────────────────────────────────────┐
│                    Airflow Orchestration                 │
│  (Schedules & monitors pipeline via SparkSubmitOperator) │
└────────────────────┬────────────────────────────────────┘
                     │
                     ▼
         ┌──────────────────────┐
         │   Spark Master       │
         │   (Job Coordinator)  │
         └─────────┬────────────┘
                   │
          ┌────────┴────────┐
          ▼                 ▼
    ┌──────────┐      ┌──────────┐
    │  Worker  │      │  Worker  │
    │   #1     │      │   #2     │
    └──────────┘      └──────────┘
          │                 │
          └────────┬────────┘
                   ▼
         ┌──────────────────┐
         │  MinIO (S3 Store) │
         │  Delta Lake Tables │
         └──────────────────┘

Data Flow:
Bronze (Raw) → Silver (Clean) → Gold (Analytics)
```

### Layers:

- **Bronze Layer**: Raw data ingestion from source systems (JSON files)
- **Silver Layer**: Cleaned, validated, and deduplicated data with schema enforcement
- **Gold Layer**: Business-level aggregations and analytics-ready datasets

## 🛠️ Tech Stack

| Component            | Technology              | Purpose                          |
| -------------------- | ----------------------- | -------------------------------- |
| **Orchestration**    | Apache Airflow 3.1.3    | Workflow management & scheduling |
| **Processing**       | Apache Spark 3.5.7      | Distributed data processing      |
| **Storage**          | MinIO                   | S3-compatible object storage     |
| **Table Format**     | Delta Lake 3.2.1        | ACID transactions, time travel   |
| **Containerization** | Docker & Docker Compose | Infrastructure as code           |

## 📊 Data Pipeline

### Pipeline DAGs

| DAG                     | Schedule     | Description               | Spark Jobs                                                                                                                          |
| ----------------------- | ------------ | ------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| `bronze_ingestion`      | Every 15 min | Ingest raw data to Bronze | `bronze_ingestion_job.py`                                                                                                           |
| `silver_transformation` | Every 30 min | Clean & validate data     | `silver_orders_job.py`<br>`silver_customers_job.py`<br>`silver_products_job.py`                                                     |
| `gold_aggregation`      | Hourly       | Create business metrics   | `gold_daily_sales_job.py`<br>`gold_customer_metrics_job.py`<br>`gold_product_performance_job.py`<br>`gold_payment_analytics_job.py` |

### Data Sources

- **Orders**: Transaction data with amounts, status, payment methods
- **Customers**: Customer profiles with registration info
- **Products**: Product catalog with inventory and pricing

## 🚀 Quick Start

### Prerequisites

- Docker Desktop or Docker Engine (20.10+)
- Docker Compose (2.0+)
- 8GB RAM minimum (16GB recommended)
- 20GB free disk space
- Git

### Installation Steps

#### 1. Clone/Create Project Structure

```bash
# Create project directory
mkdir ecommerce-lakehouse && cd ecommerce-lakehouse

# Create required directories
mkdir -p dags/spark_jobs data/raw logs plugins config scripts tests
```

#### 2. Project Structure

```
ecommerce-lakehouse/
├── docker-compose.yml
├── Dockerfile.airflow
├── requirements.txt
├── .env
├── README.md
├── dags/
│   ├── bronze_ingestion.py
│   ├── silver_transformation.py
│   ├── gold_aggregation.py
│   └── spark_jobs/
│       ├── bronze_ingestion_job.py
│       ├── silver_orders_job.py
│       ├── silver_customers_job.py
│       ├── silver_products_job.py
│       ├── gold_daily_sales_job.py
│       ├── gold_customer_metrics_job.py
│       ├── gold_product_performance_job.py
│       └── gold_payment_analytics_job.py
├── data/
│   └── raw/
└── scripts/
    └── setup_connections.sh
```

#### 3. Create Environment File

```bash
# Create .env file
cat > .env << EOF
AIRFLOW_UID=$(id -u)
AIRFLOW_PROJ_DIR=.
_AIRFLOW_WWW_USER_USERNAME=admin
_AIRFLOW_WWW_USER_PASSWORD=admin

# MinIO Configuration
MINIO_ROOT_USER=minioLocalAccessKey
MINIO_ROOT_PASSWORD=minioLocalSecretKey123
MINIO_ENDPOINT_URL=http://minio:9000

# Spark Configuration
SPARK_HOST=spark-master
SPARK_PORT=7077
EOF
```

#### 4. Create Dockerfile.airflow

```dockerfile
FROM apache/airflow:slim-3.1.3-python3.12

USER root

RUN apt-get update && apt-get install -y \
    netcat-openbsd \
    openjdk-17-jdk \
    bash \
    curl \
    wget \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="$JAVA_HOME/bin:${PATH}"

# Install Spark 3.5.7 (match cluster version)
RUN wget -q https://archive.apache.org/dist/spark/spark-3.5.7/spark-3.5.7-bin-hadoop3.tgz && \
    tar xzf spark-3.5.7-bin-hadoop3.tgz -C /opt && \
    mv /opt/spark-3.5.7-bin-hadoop3 /opt/spark && \
    rm spark-3.5.7-bin-hadoop3.tgz && \
    chown -R airflow:root /opt/spark

ENV SPARK_HOME=/opt/spark
ENV PATH="$SPARK_HOME/bin:$SPARK_HOME/sbin:${PATH}"

USER airflow

# Download AWS/Hadoop JARs for S3 access
RUN curl -o $AIRFLOW_HOME/hadoop-aws-3.3.4.jar \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    curl -o $AIRFLOW_HOME/aws-java-sdk-bundle-1.12.262.jar \
    https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

COPY requirements.txt /

RUN pip install --no-cache-dir --constraint \
    "https://raw.githubusercontent.com/apache/airflow/constraints-3.1.3/constraints-3.12.txt" \
    -r /requirements.txt
```

#### 5. Create requirements.txt

```txt
apache-airflow==3.1.3
apache-airflow-providers-amazon==8.30.0
apache-airflow-providers-apache-spark==4.12.0
pyspark==3.5.3
delta-spark==3.2.1
pandas==2.2.2
boto3==1.35.72
faker==33.1.0
```

#### 6. Start Infrastructure

```bash
# Build and start all services
docker-compose build
docker-compose up -d

# Check services are running
docker-compose ps
```

#### 7. Setup Spark Connection

Create `scripts/setup_connections.sh`:

```bash
#!/bin/bash
echo "Setting up Airflow Spark connection..."

docker exec -it $(docker ps -qf "name=airflow-webserver") \
  airflow connections add spark_default \
    --conn-type spark \
    --conn-host spark://spark-master \
    --conn-port 7077

echo "✓ Spark connection created!"
```

Run it:

```bash
chmod +x scripts/setup_connections.sh
./scripts/setup_connections.sh
```

#### 8. Access Interfaces

| Interface           | URL                   | Credentials                                  |
| ------------------- | --------------------- | -------------------------------------------- |
| **Airflow UI**      | http://localhost:8080 | admin / admin                                |
| **MinIO Console**   | http://localhost:9001 | minioLocalAccessKey / minioLocalSecretKey123 |
| **Spark Master UI** | http://localhost:8081 | No auth                                      |

#### 9. Enable & Run DAGs

1. Go to Airflow UI (http://localhost:8080)
2. Toggle ON all 3 DAGs:
   - `bronze_ingestion`
   - `silver_transformation`
   - `gold_aggregation`
3. Manually trigger `bronze_ingestion` or wait for schedule

## 📁 MinIO Buckets Structure

```
minio/
├── bronze/
│   └── ecommerce/
│       ├── orders/           # Raw order transactions
│       ├── customers/        # Raw customer data
│       └── products/         # Raw product catalog
├── silver/
│   └── ecommerce/
│       ├── orders_clean/     # Validated orders
│       ├── customers_clean/  # Deduplicated customers
│       └── products_clean/   # Enriched products
└── gold/
    └── ecommerce/
        ├── daily_sales_summary/      # Sales KPIs by day
        ├── customer_metrics/         # Customer LTV analysis
        ├── product_performance/      # Inventory analytics
        └── payment_analytics/        # Payment method trends
```

## 🔧 Key Configurations

### Spark Job Submission

All DAGs use `SparkSubmitOperator` with these common configs:

```python
SparkSubmitOperator(
    task_id='task_name',
    application='/opt/airflow/dags/spark_jobs/job_name.py',
    conn_id='spark_default',
    conf={
        'spark.sql.extensions': 'io.delta.sql.DeltaSparkSessionExtension',
        'spark.sql.catalog.spark_catalog': 'org.apache.spark.sql.delta.catalog.DeltaCatalog',
        'spark.hadoop.fs.s3a.endpoint': 'http://minio:9000',
        'spark.hadoop.fs.s3a.access.key': 'minioLocalAccessKey',
        'spark.hadoop.fs.s3a.secret.key': 'minioLocalSecretKey123',
        'spark.hadoop.fs.s3a.path.style.access': 'true',
        'spark.hadoop.fs.s3a.impl': 'org.apache.hadoop.fs.s3a.S3AFileSystem',
        'spark.hadoop.fs.s3a.connection.ssl.enabled': 'false',
    },
    packages='io.delta:delta-spark_2.12:3.2.1,org.apache.hadoop:hadoop-aws:3.3.4',
    verbose=True,
)
```

### JSON Data Format

**Important:** Spark jobs read JSON with `multiLine=true` for array format:

```python
# In all spark jobs
orders_df = spark.read.option("multiLine", "true").json(f'{data_dir}/orders_{date_str}.json')
```

Generated JSON format:

```json
[
  {"order_id": "ORD-1", "customer_id": "CUST-1", ...},
  {"order_id": "ORD-2", "customer_id": "CUST-2", ...}
]
```

## 📊 Delta Lake Features

This project leverages Delta Lake's advanced features:

- **ACID Transactions**: Ensures data consistency across concurrent operations
- **Time Travel**: Query historical versions of data
- **Schema Evolution**: Handle schema changes gracefully with `mergeSchema`
- **Upserts (MERGE)**: Efficient incremental updates in Silver/Gold layers
- **Audit Trail**: Track all changes with versioning

### Example: Time Travel Query

```python
# Query data from 1 hour ago
df = spark.read.format("delta") \
    .option("timestampAsOf", "2024-12-01 14:00:00") \
    .load("s3a://gold/ecommerce/daily_sales_summary")

# Query specific version
df = spark.read.format("delta") \
    .option("versionAsOf", 5) \
    .load("s3a://gold/ecommerce/customer_metrics")
```

## 🧪 Testing & Debugging

### View Generated Data

```bash
# Check raw JSON files
docker exec -it $(docker ps -qf "name=airflow-webserver") \
  cat /opt/airflow/data/raw/orders_*.json | head -50
```

### Query Delta Tables

```bash
# Enter Spark master container
docker exec -it spark-master /bin/bash

# Start PySpark with Delta support
/opt/spark/bin/pyspark \
  --packages io.delta:delta-spark_2.12:3.2.1,org.apache.hadoop:hadoop-aws:3.3.4 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key=minioLocalAccessKey \
  --conf spark.hadoop.fs.s3a.secret.key=minioLocalSecretKey123 \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem

# Query Gold layer
df = spark.read.format("delta").load("s3a://gold/ecommerce/daily_sales_summary")
df.show(20, False)
df.printSchema()
```

### Monitor Logs

```bash
# All services
docker-compose logs -f

# Specific service
docker-compose logs -f airflow-scheduler
docker-compose logs -f spark-master
docker-compose logs -f spark-worker

# View Airflow task logs in UI for detailed errors
```

## 🛡️ Common Issues & Solutions

### 1. Spark Submit Error: "Cannot parse Master URL"

**Problem:** Missing `spark://` protocol in connection

**Solution:**

```bash
docker exec -it $(docker ps -qf "name=airflow-webserver") \
  airflow connections delete spark_default

docker exec -it $(docker ps -qf "name=airflow-webserver") \
  airflow connections add spark_default \
    --conn-type spark \
    --conn-host spark://spark-master \
    --conn-port 7077
```

### 2. Scala Version Mismatch Error

**Problem:** `InvalidClassException: scala.collection.immutable.ArraySeq`

**Solution:** Ensure Spark versions match:

- Airflow Dockerfile: `spark-3.5.7-bin-hadoop3.tgz`
- docker-compose.yml: `apache/spark:3.5.7-python3`
- DAG packages: `delta-spark_2.12:3.2.1` (Scala 2.12 for Spark 3.x)

### 3. JSON Parsing Error: "\_corrupt_record"

**Problem:** JSON array format not recognized

**Solution:** Add `multiLine=true` option:

```python
df = spark.read.option("multiLine", "true").json("path/to/file.json")
```

### 4. MinIO Connection Refused

**Problem:** S3A endpoint not accessible

**Solution:** Verify MinIO is healthy:

```bash
docker-compose ps minio
curl http://localhost:9000/minio/health/live
```

### 5. Out of Memory Errors

**Solution:** Increase Docker resources:

- Docker Desktop → Settings → Resources
- Memory: 8GB minimum (16GB recommended)
- CPUs: 4 minimum

### 6. Permission Denied on Volumes

**Solution (Linux/Mac):**

```bash
sudo chown -R $USER:$USER ./data ./logs ./dags
echo "AIRFLOW_UID=$(id -u)" >> .env
docker-compose down
docker-compose up -d
```

## 🔄 Maintenance Commands

### Restart Everything

```bash
docker-compose down
docker-compose up -d
```

### Clean Restart (Deletes All Data)

```bash
docker-compose down -v
docker-compose build --no-cache
docker-compose up -d
./scripts/setup_connections.sh
```

### View Spark Application History

```bash
# Spark UI shows running and completed applications
open http://localhost:8081
```

### Rebuild Airflow Image Only

```bash
docker-compose build airflow-webserver
docker-compose up -d airflow-webserver airflow-scheduler
```

## 📈 Monitoring & Observability

### Airflow UI (http://localhost:8080)

- DAG runs and task status
- Task logs and error details
- Gantt charts for execution timeline
- Connection and variable management

### Spark UI (http://localhost:8081)

- Active workers and resource usage
- Running and completed applications
- Job stages and task execution details
- Executor memory and storage

### MinIO Console (http://localhost:9001)

- Bucket storage usage
- Object browser
- Access logs
- Performance metrics

## 🎯 Production Considerations

This is a **learning/portfolio project**. For production:

1. **Security**:
   - Use secrets management (Vault, AWS Secrets Manager)
   - Enable SSL/TLS for all services
   - Implement IAM roles for MinIO
   - Use private networks

2. **Scalability**:
   - Add more Spark workers
   - Use external metadata store (AWS Glue, Hive Metastore)
   - Implement data partitioning
   - Add resource quotas

3. **Reliability**:
   - Enable Airflow HA with CeleryExecutor
   - Set up monitoring (Prometheus, Grafana)
   - Implement alerting
   - Add data quality checks

4. **Performance**:
   - Tune Spark configurations
   - Optimize Delta table compaction
   - Implement caching strategies
   - Add indexes where needed

## 📚 Learning Resources

- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [Apache Spark Documentation](https://spark.apache.org/docs/latest/)
- [Delta Lake Documentation](https://docs.delta.io/)
- [MinIO Documentation](https://min.io/docs/)
- [Data Lakehouse Concepts](https://www.databricks.com/glossary/data-lakehouse)

## 🤝 Contributing

This is a learning project. Feel free to:

1. Fork the repository
2. Create a feature branch
3. Make improvements
4. Submit a pull request

## 📄 License

This project is licensed under the MIT License.

## 🎯 Project Highlights for Portfolio

✅ **Modern Data Architecture**: Medallion lakehouse pattern  
✅ **Distributed Processing**: True Spark cluster with master/workers  
✅ **ACID Compliance**: Delta Lake for data reliability  
✅ **Cloud-Native**: S3-compatible storage (MinIO)  
✅ **Production Patterns**: Error handling, logging, monitoring  
✅ **Scalable Design**: Easy to add workers and data sources  
✅ **Industry Tools**: Airflow 3.x, Spark 3.5, Delta Lake  
✅ **Containerized**: Docker Compose for reproducibility

---

**Built for learning Data Engineering concepts and portfolio demonstration** 🚀

**Questions?** Check the troubleshooting section or review Airflow/Spark logs for detailed error messages.
