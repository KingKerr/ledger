FROM python:3.11-slim
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    DAGSTER_HOME=/app/.dagster
WORKDIR /app
COPY pyproject.toml .
RUN mkdir -p src/ledger && touch src/ledger/__init__.py \
    && pip install --no-cache-dir -e ".[dev]"
COPY . .
RUN mkdir -p $DAGSTER_HOME