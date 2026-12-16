# SMART ENERGY BIG DATA ANALYTICS — V2.0.0

Smart Energy Consumption Analytics System using Apache Spark and Hadoop HDFS.

**Project 30 — Smart Electricity Consumption Analytics**

## Overview

An end-to-end Big Data analytics system for simulated smart meter readings, electricity consumption analysis, peak demand monitoring, estimated electricity costs, anomaly detection and near-real-time event monitoring.

## Technology Stack

| Component | Technology |
|---|---|
| Programming | Python 3.11 |
| Distributed processing engine | Apache Spark 3.5.3 |
| Big Data storage | Hadoop HDFS 3.3.4 |
| Infrastructure | Docker |
| Data format | Parquet, CSV, JSON Lines |
| Data generation | NumPy, Pandas, PyArrow |
| Stream processing | Spark Structured Streaming |
| Serving | DuckDB |
| Dashboard | Streamlit, Plotly |
| Automation | Windows PowerShell |
| Version control | Git, GitHub |

## System Architecture

```mermaid
flowchart TD
    A[Synthetic Data Generator] --> B[Hadoop HDFS Raw]
    B --> C[Spark Bronze]
    C --> D[Silver Data Quality]
    D --> E[Quarantine]
    D --> F[Consumption Engine]
    F --> G[Cost Analytics]
    F --> H[Anomaly Detection]
    F --> I[Business Aggregation]
    G --> J[Gold Layer]
    H --> J
    I --> J
    J --> K[DuckDB Serving]
    K --> L[Streamlit Dashboard]
    B --> M[Batch Benchmark]
    B --> N[Event Replay]
    N --> O[Structured Streaming]
    O --> P[Checkpoint]
    O --> Q[Streaming Benchmark Sink]
```

## Dataset Scale

| Profile | Readings | Meters |
|---|---:|---:|
| SMALL | 576,000 | 200 |
| MEDIUM | 2,880,000 | 1,000 |
| LARGE | 5,760,000 | 2,000 |

The datasets contain simulated electricity readings covering 60 days at 30-minute intervals.

## Features

- Configurable synthetic data generator with reproducible random seeds.
- HDFS-based Bronze, Silver and Gold processing pipelines.
- Schema validation, deduplication and quarantine.
- Electricity consumption and peak demand analysis.
- Simulated tariff and electricity cost estimation.
- Capacity-based and statistical anomaly detection.
- Structured Streaming with event-time watermark and checkpoints.
- Controlled batch performance benchmark.
- Streaming latency, throughput and backlog measurement.
- Checkpoint restart and idempotent sink recovery tests.
- Interactive business intelligence dashboard.

## Batch Benchmark

| Profile | SortMergeJoin | BroadcastHashJoin | Speedup |
|---|---:|---:|---:|
| SMALL | 1.556 s | 0.959 s | 1.623x |
| MEDIUM | 2.057 s | 1.371 s | 1.500x |
| LARGE | 3.088 s | 2.518 s | 1.226x |

18 measured runs and 6 warm-up runs were completed successfully. All 24 runs were independently reconciled.

## Streaming Benchmark

| Metric | 100 events/s | 1,000 events/s |
|---|---:|---:|
| Published events | 12,000 | 12,000 |
| Unique processed events | 11,894 | 11,894 |
| Effective throughput | 94.33/s | 651.28/s |
| P95 latency | 7.391 s | 6.532 s |
| Maximum observed backlog | 1,000 | 7,000 |
| Final backlog | 0 | 0 |

The project passed 30 reliability checks covering watermark behavior, checkpoint restart and recovery from a controlled post-sink application failure.

## Quick Start

### 1. Create Python environment

```powershell
py -3.11 -m venv .venv

.\.venv\Scripts\Activate.ps1

python -m pip install -r requirements.txt
```

### 2. Configure environment

Install Java 11, Docker Desktop and the required Windows Hadoop native binaries.

Review local installation paths in:

```text
07_scripts/setup/Set-Environment.ps1
```

Then run:

```powershell
. .\07_scripts\setup\Set-Environment.ps1
```

### 3. Start HDFS

```powershell
.\09_infrastructure\hdfs\scripts\Start-HDFS.ps1

.\09_infrastructure\hdfs\scripts\Test-HDFS.ps1
```

NameNode Web UI:

http://localhost:9870

### 4. Check Generator V2

```powershell
python .\03_src\generator\generate_v2.py --help

python .\03_src\generator\generate_v2.py --profile DEV --dry-run
```

### 5. Launch Dashboard

After preparing the required Gold Serving datasets:

```powershell
python -m streamlit run .\05_dashboard\app.py
```

Dashboard:

http://localhost:8501

## Repository Structure

```text
SMART_ENERGY_BIGDATA/
├── 01_docs/
├── 02_config/
├── 03_src/
│   ├── analytics/
│   ├── batch/
│   ├── benchmark/
│   ├── common/
│   ├── generator/
│   ├── replay/
│   ├── storage/
│   └── streaming/
├── 05_dashboard/
├── 06_tests/
├── 07_scripts/
├── 09_infrastructure/
├── .gitignore
├── README.md
└── requirements.txt
```

Generated datasets, runtime checkpoints, logs, release archives and virtual environments are excluded from Git.

## Validation Evidence

The historical acceptance manifests for M15–M18 are available under:

```text
06_tests/evidence/
```

These manifests document the original accepted experiments before the V2 source cleanup.

Large runtime datasets and experimental artifacts must be regenerated or restored separately. The repository alone does not contain a populated HDFS Data Lake or a complete runtime snapshot.

## Limitations

- The tested Spark deployment uses local[4].
- HDFS contains one NameNode and one DataNode, with replication factor 1.
- Streaming uses a file-based source rather than Kafka.
- The streaming experiment does not establish sustained processing at 1,000 events per second.
- Electricity readings and tariffs are simulated.
- Benchmark throughput represents specific measured queries and workloads.
- The V2 source cleanup preserves historical acceptance evidence; runtime compatibility must be validated after refactoring.

## Version History

- **V1.0.0:** Initial local Spark analytics system.
- **V1.1:** HDFS integration, scalable generator and advanced performance benchmarks.
- **V2.0.0:** Consolidated HDFS-first source structure and repository cleanup.

## Academic Purpose

Developed for educational and research purposes in Big Data and Data Engineering.