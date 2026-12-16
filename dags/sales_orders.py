"""Manually verify the lakehouse and run the generated sales example."""
from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

# Use the Spark image's Python for the driver and its workers.
spark_env = {"PYTHONPATH": "/workspace", "PYSPARK_PYTHON": "/usr/local/bin/python"}

with DAG(
    dag_id="sales_orders",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"execution_timeout": timedelta(minutes=10)},
    tags=["pyspark", "delta"],
) as dag:
    check_warehouse = BashOperator(
        task_id="check_warehouse",
        env=spark_env,
        append_env=True,
        bash_command="""set -e
/usr/local/bin/python - <<'PYTHON'
import os
import boto3
from sas_runtime import create_delta_session

s3 = boto3.client("s3", endpoint_url=os.environ["MINIO_ENDPOINT"])
s3.head_bucket(Bucket="warehouse")
spark = create_delta_session()
try:
    print("Hive databases:", spark.sql("SHOW DATABASES").count())
finally:
    spark.stop()
PYTHON""",
    )
    verify_sales = BashOperator(
        task_id="verify_sales",
        env=spark_env,
        append_env=True,
        bash_command="/usr/local/bin/python /workspace/examples/native_inputs/check_lazy.py",
    )
    check_warehouse >> verify_sales
