FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir ".[anthropic]"
ENV PYTHONPATH=/app/src
CMD ["python", "-m", "pipeline.main"]
