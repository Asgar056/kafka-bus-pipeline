FROM python:3.12-slim
RUN useradd --create-home --uid 1000 app && mkdir -p /app/data && chown app:app /app/data
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY src ./src
COPY migrations ./migrations
ENV PYTHONPATH=/app/src PYTHONUNBUFFERED=1
USER app
CMD ["python", "-m", "pipeline.consumer"]
