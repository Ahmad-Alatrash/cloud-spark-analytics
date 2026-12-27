FROM python:3.11-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 SPARK_HOME=/opt/spark
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl ca-certificates procps && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && ln -s /usr/local/lib/python3.11/site-packages/pyspark /opt/spark
# Spark 3.5.4 bundles Hadoop 3.3.4. Use the matching AWS S3A connector and SDK.
RUN curl --fail --location --retry 3 https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar -o /opt/spark/jars/hadoop-aws-3.3.4.jar && \
    curl --fail --location --retry 3 https://repo.maven.apache.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar -o /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar
ENV PATH="/opt/spark/bin:${PATH}" PYSPARK_PYTHON=python3 SPARK_DAEMON_MEMORY=512m
COPY . /app
CMD ["uvicorn","app:app","--host","0.0.0.0","--port","8000","--workers","1"]
