#!/usr/bin/env bash
# Run manually in the cloud VS Code terminal. Never auto-create paid resources.
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ "${CODESPACES:-}" != true || -z "${CODESPACE_NAME:-}" ]]; then
  echo "Run this script inside an actual GitHub Codespace, not your local PC." >&2
  exit 2
fi
export CLOUD_PLATFORM=github-codespaces
if ! docker info >/dev/null 2>&1; then
  echo "Docker daemon is unavailable. Use Codespaces: Rebuild Container once to install the Docker-in-Docker feature." >&2
  exit 3
fi
cores=$(nproc)
if [[ "$cores" -ge 8 ]]; then
  suggested=8; executor=2g; driver=2g
elif [[ "$cores" -ge 4 ]]; then
  suggested=4; executor=1g; driver=1g
elif [[ "$cores" -ge 2 ]]; then
  suggested=2; executor=1g; driver=1g
else
  suggested=1; executor=1g; driver=1g
fi
workers="${SPARK_WORKERS_OVERRIDE:-$suggested}"
case "$workers" in 1|2|4|8) ;; *) echo "Invalid worker count";exit 4;; esac
if (( workers > cores )); then echo "Requested $workers worker cores but only $cores VM cores are available." >&2;exit 4;fi
mkdir -p .cloud-data/seaweedfs .cloud-data/mongo
if [[ ! -f .env ]]; then
  umask 077
  cat > .env <<ENV
S3_BUCKET=spark-analytics
MINIO_ROOT_USER=analytics
MINIO_ROOT_PASSWORD=$(openssl rand -hex 24)
MONGO_INITDB_ROOT_USERNAME=analytics
MONGO_INITDB_ROOT_PASSWORD=$(openssl rand -hex 24)
SPARK_WORKERS=$workers
SPARK_EXECUTOR_MEMORY=$executor
SPARK_DRIVER_MEMORY=$driver
MAX_UPLOAD_MB=1024
APP_PORT=8000
ENV
fi
export SPARK_WORKERS="$workers"
export SPARK_EXECUTOR_MEMORY="$executor"
export SPARK_DRIVER_MEMORY="$driver"
echo "GitHub Codespaces: $cores virtual CPUs; $workers one-core Spark workers."
echo "First build downloads Spark and S3A dependencies. This consumes included Codespaces time and storage."
docker compose build spark-master
docker compose up -d --scale "spark-worker=$workers"
docker compose ps
echo "Waiting for cloud workers and object storage..."
deadline=$((SECONDS+180))
while (( SECONDS < deadline )); do
  if response=$(curl -fsS http://localhost:8000/api/cluster 2>/dev/null) && python3 - "$response" "$workers" <<'PY'
import sys,json
d=json.loads(sys.argv[1])
assert d.get("cloud_platform")=="github-codespaces"
assert d.get("storage_provider")=="s3"
assert d.get("workers",0)>=int(sys.argv[2])
print(json.dumps(d,indent=2))
PY
  then echo "Ready. Open port 8000 in the Ports panel.";exit 0;fi
  sleep 5
done
echo "Not yet ready. Check: docker compose logs --tail=100 app spark-master seaweedfs" >&2
exit 5
