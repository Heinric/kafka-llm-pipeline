FROM python:3.12-slim
# Debian security fixes (e.g. OpenSSL) can land before the python:3.12-slim tag is rebuilt
RUN apt-get update \
 && apt-get upgrade -y --no-install-recommends \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir ".[anthropic]" \
 && useradd --system --uid 10001 --no-create-home app
ENV PYTHONPATH=/app/src PYTHONDONTWRITEBYTECODE=1
USER 10001
CMD ["python", "-m", "pipeline.main"]
