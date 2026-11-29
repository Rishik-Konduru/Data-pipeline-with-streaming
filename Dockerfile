# One image for the producer and the Spark job: Python 3.12 plus a JRE for Spark (local mode).
# The JRE is copied from the official Temurin image, so there's no apt step.
FROM eclipse-temurin:21-jre AS jre

FROM python:3.12-slim
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk PATH=/opt/java/openjdk/bin:$PATH

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY mta_stream mta_stream
COPY sql sql
COPY scripts scripts
COPY tests/fixtures tests/fixtures

# Resolve the Kafka connector jars at build time so containers start without Maven access.
RUN python -c "from mta_stream.stream_job import spark_session; spark_session().stop()"

ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "-m"]
CMD ["mta_stream.producer"]
