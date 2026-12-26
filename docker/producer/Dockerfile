# Small image for the service that simulates core-banking activity.
FROM python:3.12-slim
RUN pip install --no-cache-dir Faker==40.54.0 psycopg2-binary==2.9.13
COPY src /app/src
ENV PYTHONPATH=/app/src
USER 1000
CMD ["python", "-m", "bank_pipeline.producer.service"]
