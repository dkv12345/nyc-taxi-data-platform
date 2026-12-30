FROM apache/airflow:2.9.3-python3.11

USER root

# Cài dbt vào virtualenv riêng để tránh xung đột dependency với Airflow
RUN python3 -m venv /opt/dbt_venv \
    && /opt/dbt_venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/dbt_venv/bin/pip install --no-cache-dir \
       dbt-core==1.8.7 \
       dbt-athena-community==1.8.4 \
    && ln -s /opt/dbt_venv/bin/dbt /usr/local/bin/dbt \
    && chown -R airflow:0 /opt/dbt_venv

USER airflow

# Cài boto3, pyyaml và AWS provider theo constraints chuẩn của Airflow 2.9.3
RUN pip install --no-cache-dir \
    boto3 \
    pyyaml \
    apache-airflow-providers-amazon \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.9.3/constraints-3.11.txt"

# The Airflow 2.9 constraints pin botocore before S3 conditional PutObject
# parameters were modeled. The atomic Silver lease needs IfNoneMatch/IfMatch.
RUN pip install --no-cache-dir --upgrade \
    "boto3>=1.36.5,<1.37.0" \
    "botocore>=1.36.5,<1.37.0"
