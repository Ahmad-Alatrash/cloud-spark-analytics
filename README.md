# Cloud Spark Analytics

A cloud-based parallel data processing service that enables users to upload, prepare, analyze, and explore datasets using **Apache Spark** through a web interface.

**Course:** Cloud and Distributed Systems (SICT 4313)  
**University:** Islamic University of Gaza — Faculty of Information Technology  
**Instructor:** Dr. Rebhi S. Baraka

## Overview

Cloud Spark Analytics combines cloud computing, containerization, distributed data processing, object storage, and machine learning in a single application. Users can submit analytics jobs without writing Spark code, select the number of Spark workers, monitor execution, and download results.

The project also evaluates the impact of different worker configurations on processing time, speedup, and parallel efficiency.

## Features

- Upload and inspect CSV, JSON, and Parquet datasets.
- View dataset statistics, column types, missing values, and distinct-value estimates.
- Prepare data by handling missing values and removing duplicate records.
- Select and execute four analytical operations:
  - **Linear Regression** — supervised learning.
  - **K-means Clustering** — unsupervised learning.
  - **Pearson Correlation** — feature relationship analysis.
  - **Grouped Aggregation** — counts, averages, and sums by category.
- Configure the number of Spark workers for each job.
- Monitor job status, execution time, and job history.
- View and download analytical results, models, prepared data, and execution logs.

## System Architecture

The application runs on GitHub Codespaces using Docker Compose. A FastAPI service receives user requests, submits Spark jobs, and manages the results. Apache Spark executes the processing tasks using standalone worker containers. MongoDB stores dataset and job metadata, while SeaweedFS provides S3-compatible object storage for source files and outputs.

```mermaid
flowchart TD
    U[User / Web Interface] --> A[FastAPI Application]
    A --> M[(MongoDB)]
    A --> S[(SeaweedFS S3 Storage)]
    A --> D[Spark Driver]
    D --> SM[Spark Master]
    SM --> W1[Worker 1]
    SM --> W2[Worker 2]
    SM --> W3[Worker 3]
    SM --> W4[Worker 4]
    W1 <--> S
    W2 <--> S
    W3 <--> S
    W4 <--> S
```

The four workers run in separate containers on the same cloud virtual machine. Spark accesses object storage through the Hadoop S3A connector.

## Technology Stack

| Component | Technology |
| --- | --- |
| Frontend | HTML, CSS, JavaScript |
| Backend | Python 3.11, FastAPI |
| Parallel processing | Apache Spark 3.5.4, PySpark |
| Machine learning | Spark MLlib |
| Metadata database | MongoDB 7 |
| Object storage | SeaweedFS (S3-compatible) |
| Containerization | Docker, Docker Compose |
| Cloud platform | GitHub Codespaces |

## Datasets

The project uses two real-world datasets from the [NYC Taxi and Limousine Commission (TLC)](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), both for January 2024.

| Dataset | Records | Columns | File size |
| --- | ---: | ---: | ---: |
| Green Taxi Trip Records | 56,551 | 20 | 1.30 MiB |
| Yellow Taxi Trip Records | 2,964,624 | 19 | 47.65 MiB |

Both datasets were successfully inspected and processed. The Yellow Taxi dataset was used for the performance evaluation.

## Performance Evaluation

The experiments were conducted on a real GitHub Codespaces cloud VM with 4 virtual CPU cores and four registered Spark workers. Linear Regression and K-means were executed using 1, 2, and 4 worker/executor slots, with three repetitions for each configuration.

The results below represent **18 completed and verified benchmark runs**.

| Operation | Workers | Mean processing time (s) | Speedup | Efficiency |
| --- | ---: | ---: | ---: | ---: |
| Linear Regression | 1 | 46.288 | 1.000 | 100.00% |
| Linear Regression | 2 | 46.739 | 0.990 | 49.52% |
| Linear Regression | 4 | 58.800 | 0.787 | 19.68% |
| K-means Clustering | 1 | 71.826 | 1.000 | 100.00% |
| K-means Clustering | 2 | 70.777 | 1.015 | 50.74% |
| K-means Clustering | 4 | 89.906 | 0.799 | 19.97% |

Speedup is calculated as `T1 / Tn`, and efficiency as `Speedup / n`.

The results show that increasing the number of workers does not necessarily improve performance. The workers share one VM, and scheduling, communication, and resource contention can outweigh the benefits of parallel processing. The 8-worker configuration was not available on the selected cloud machine.

## Getting Started

1. Open the [GitHub repository](https://github.com/Ahmad-Alatrash/cloud-spark-analytics).
2. Select **Code → Codespaces** and create or open a Codespace. The environment requires Docker and Docker Compose.
3. Open the project directory and start the services:

   ```bash
   cd Codespaces_Cloud_Spark_Analytics
   bash scripts/start_codespaces.sh
   ```

   If the source files are already located at the repository root, skip the `cd` command.

4. Verify that the workers are registered:

   ```bash
   curl -fsS http://localhost:8000/api/cluster
   ```

5. Open the forwarded port **8000** from the Ports panel to access the application. Port **8080** provides the Spark Master dashboard and should remain private.

The startup script detects the available CPU cores, configures the cluster, generates private service credentials, and starts the containers.

### Using the Application

1. Upload a supported dataset and wait for inspection.
2. Select a dataset and an operation.
3. Configure the required parameters, missing-value handling, and worker count.
4. Submit the Spark job and monitor its status.
5. View or download the results after the job is completed.

## Project Structure

```text
Codespaces_Cloud_Spark_Analytics/
├── app.py              # FastAPI application and API endpoints
├── spark_job.py         # Spark processing and analytics
├── runner.py           # Job scheduling and execution
├── models.py           # Request validation
├── config.py           # Application configuration
├── storage.py          # S3 object storage integration
├── store.py            # MongoDB metadata management
├── web/               # Web interface
├── scripts/           # Deployment and benchmark scripts
├── tests/             # Local tests
├── docs/              # Architecture and project documentation
├── compose.yaml       # Container services
├── Dockerfile         # Spark and application runtime
└── requirements.txt   # Python dependencies
```

## Project Links

- **Source code:** [GitHub Repository](https://github.com/Ahmad-Alatrash/cloud-spark-analytics)
- **Live application:** [Cloud Spark Analytics](https://vigilant-trout-pg94w4rvvg7f66gp-8000.app.github.dev)

The live application is available while the original Codespace is running and its forwarded port is accessible. The repository may require an invitation if it is private.

## Limitations

This is an academic cloud-computing project rather than a production hosting service. SeaweedFS is self-hosted S3-compatible storage on the cloud VM, not an externally managed AWS S3 bucket. Performance depends on available CPU, memory, workload size, and resource-sharing overhead.

The application has no public-user authentication. Service credentials and runtime storage must not be committed to GitHub. Public access should be enabled only when needed for a demonstration using non-sensitive datasets.
