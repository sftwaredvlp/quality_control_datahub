FROM apache/airflow:2.9.2-python3.11

# Avoid interactive apt dialogues
ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    KAGGLE_CONFIG_DIR=/opt/airflow/.kaggle

USER root
# (Optional) system deps if needed later
RUN apt-get update -y && apt-get install -y --no-install-recommends \
    build-essential \
    openjdk-17-jre-headless \
    ca-certificates-java \
    procps \
    && java -version \
    && ls -l /usr/lib/jvm \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="$JAVA_HOME/bin:$PATH"

USER airflow
COPY docker/requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

# Ensure kaggle dir exists (credentials mounted at runtime)
RUN mkdir -p /opt/airflow/.kaggle && chmod 700 /opt/airflow/.kaggle

