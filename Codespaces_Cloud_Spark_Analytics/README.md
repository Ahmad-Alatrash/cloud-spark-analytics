# Cloud-Based Parallel Data Processing Service

SICT 4313 — Islamic University of Gaza. Python/FastAPI, PySpark 3.5.4, Spark Standalone, MinIO (S3-compatible object storage), MongoDB and Docker Compose on GitHub Codespaces.

**Deployment design:** one actual cloud VM allocated by GitHub Codespaces, with separate containerized services and 1/2/4/8 Spark worker configurations, one executor core per worker. MinIO is a self-hosted private object store on the same cloud VM and is accessed by Spark via S3A, not by local dataset paths. It is not AWS S3, nor a separately managed storage service. See project requirements regarding equivalent worker configurations. Live deployment and measurements must be verified before final submission.

## 1. Create your repository and Codespace

1. Open https://github.com/new, create a repository under your **personal** account (e.g., cloud-spark-analytics). Private is fine while preparing.
2. Extract the source ZIP. Upload the contents of the extracted folder (including hidden .devcontainer, .gitignore and .dockerignore) to the **root** of your new GitHub repository. Use Add file → Upload files, then commit. Confirm .devcontainer/devcontainer.json is present; nested project folders will prevent automatic devcontainer detection.
3. In the repository click **Code → Codespaces → ... → New with options**. Choose an 8-core/32 GB machine type if available. If unavailable, choose 4-core or 2-core and document the actual configuration. Ensure your personal account has remaining included Codespaces time and storage. GitHub Free personal accounts include 120 core-hours per month (approx. 15 active hours on 8 cores if unused) and 15 GB-month storage. Do not add a payment method or enable paid usage if you require a free-only project. The Codespace stops when the quota runs out or after idle timeout.
4. Wait for the browser VS Code workspace to open. If you created the Codespace before uploading .devcontainer, use the command palette (Ctrl+Shift+P) → **Codespaces: Rebuild Container** once. This feature installs Docker and Docker Compose inside the cloud development environment.

## 2. Start the app on your cloud VM

In the Codespace terminal (not your local terminal):

    bash scripts/start_codespaces.sh

This checks that the session is a real Codespace, uses the available number of CPU cores, generates random private service credentials in .env (git ignored), builds the Spark image, and starts MongoDB, MinIO, the Spark master, the worker containers and FastAPI.

- The first build may take several minutes. On 8 vCPUs, there will be eight registered workers, one executor core and 2 GB executor memory assigned to each. On four or two vCPUs, only the corresponding worker count is used, with 1 GB executor/driver memory. Do not claim eight workers if you only have four.
- Run curl http://localhost:8000/api/cluster and take a screenshot of the observed state.
- In **PORTS**, open port **8000** by clicking the forwarded URL. Port 8080 is Spark master UI; keep it **Private**. When no work is running, eight registered workers and eight free cores is expected for the full configuration.
- If asked to create a new environment with more resources, choose the corresponding machine type through https://github.com/codespaces; check quota before starting. Keep the machine size fixed during the benchmarks.
- For errors: docker compose ps; docker compose logs --tail=100 app spark-master minio.

Public demonstration: when ready to share with the instructor, port 8000 may be made public temporarily (PORTS → right-click → Port Visibility → Public) if allowed by your account policy. The app is login-free; do not expose private data, credentials or internal ports, and make the app private again after the demonstration. **A Codespace is a temporary development environment, not a continuously running hosting service.** Its link works only while the Codespace and containers are running. For grading, coordinate a live session or provide the recorded demonstration and source link. Keep the repository accessible to the instructor when required.

Persistence: the MongoDB and MinIO data directories are under .cloud-data/, which is git-ignored and resides in the persistent workspace. Codespace deletion or expiry can delete that storage, so export the experimental evidence and required outputs first. Do not push .env, .cloud-data, raw datasets or confidential results to GitHub. Stop the Codespace from the GitHub Codespaces list whenever not using it; closing your browser alone is not a reliable cost-control step.

## 3. Choose two real datasets

The course requires real datasets. Use supplied/approved open data. Example candidate: two substantial Yellow Taxi Trip Records Parquet releases from the official NYC TLC data repository https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page . Record each actual source URL, release, byte size, rows, columns, and missing statistics. Verify the columns before choosing parameters. Pick at least one dataset large enough to make processing parallelism meaningful while fitting your free Codespaces storage quota. No third-party dataset is bundled and the synthetic sample in tests is for validation only.

Upload from the web interface; wait for Spark inspection. If the upload is too large for the browser proxy, use the internal API on the Codespace terminal:

    curl -fsS -F "file=@path/to/dataset.parquet" http://localhost:8000/api/datasets

## 4. Use the application

1. Upload CSV, JSON or Parquet. Spark reads the raw object from the private MinIO bucket and reports row/column count, types, missing counts/percentages, estimated distinct values, minima/maxima, means, source bytes and partition count.
2. Select a dataset. Choose missing-value handling (drop or mean/string fill) and optional duplicate removal. Submit and review the prepared result and downloadable Parquet.
3. Select linear regression (supervised), K-means (unsupervised), Pearson correlation or grouped aggregation. Specify valid features, target, k, grouping or metric as appropriate and select workers.
4. Watch queued/running/completed/failed status, timestamps, errors and execution duration. Completed jobs include JSON summaries, output files and logs. Download the output parts as needed.
5. Repeat with the second dataset. Collect screenshot evidence from the actual running Codespace, app, Spark master UI and completed jobs.

## 5. Benchmark (actual measurements only)

The benchmark uses two tasks, one fixed dataset, identical parameters, fixed input and shuffle partition count (32), and three repetitions per worker configuration. Obtain an inspected dataset ID from the UI or curl http://localhost:8000/api/datasets. Replace the ID and verify feature columns in the benchmark configuration.

    cp scripts/benchmark_params.example.json benchmark_params.json
    nano benchmark_params.json
    python3 scripts/benchmark.py --config benchmark_params.json --out results/experiment1

If the available Codespace has only four cores, use --workers 1,2,4 (18 runs); if it has only two cores, use --workers 1,2 (12 runs). The project specification permits the closest available configurations, with an explicit limitation; the full four configurations are preferred. **Never label these as eight-worker runs.**

The script rejects local or mismatched executor counts. It verifies the actual number of Spark executors before and after processing. Processing time starts after executor registration and includes reading, preparation, computation and output persistence; wall time includes Spark startup and shutdown. It records all raw runs, per-job summaries, average and standard deviation, speedup (T1/Tn) and efficiency (speedup/n) in CSV/JSON and actual plotted SVG charts. Keep the Codespace active while running experiments, monitor usage, and download evidence before stopping. Do not submit other jobs during benchmarking.

## 6. Submission checklist

- Names and IDs of the team members.
- Actual GitHub repository URL, cloud Codespaces forwarded app URL (with documented availability), and live Spark screenshots.
- Dataset details, real outputs from four tasks, benchmark raw results and plots, discussion of observed scaling, limitations, cost and resource configuration.
- Report in the supplied Word template, 5–7 minute video demonstration.
- Disclose that all Spark workers share a single cloud VM, that MinIO is S3-compatible **self-hosted** cloud object storage rather than a managed external bucket, and that a free Codespace is only accessible while running.

Local tests: pip install -r requirements.txt; with Java and Spark installed run python tests/test_spark_local.py. S3 adapter mock test: install moto for development only (pip install 'moto[s3]') then python tests/test_s3_storage.py. Mock and local regression results are not substitutes for actual MinIO and Spark cluster validation.
