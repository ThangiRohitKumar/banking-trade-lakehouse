FROM python:3.11-slim-bookworm

# Spark needs a Java runtime; procps gives Spark's scripts the `ps` command
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ src/
WORKDIR /app/src
CMD ["python", "run_pipeline.py"]
