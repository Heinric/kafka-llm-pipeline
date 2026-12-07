FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir ".[anthropic]" \
 && useradd --system --uid 10001 --no-create-home app
ENV PYTHONPATH=/app/src PYTHONDONTWRITEBYTECODE=1
USER 10001
CMD ["python", "-m", "pipeline.main"]
