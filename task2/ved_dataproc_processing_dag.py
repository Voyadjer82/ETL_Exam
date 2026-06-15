import uuid
import datetime

from airflow import DAG
from airflow.utils.trigger_rule import TriggerRule
from airflow.providers.yandex.operators.yandexcloud_dataproc import (
    DataprocCreateClusterOperator,
    DataprocCreatePysparkJobOperator,
    DataprocDeleteClusterOperator,
)

YC_DP_AZ = "ru-central1-e"
YC_DP_SSH_PUBLIC_KEY = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIB3BHxRAWhUkCPGRDXJvqu9f4edBHr6mYlEXunumFRtC a5651@Voyadjer"
YC_DP_SUBNET_ID = "ajcboskf9bbfgpso9pi3"
YC_DP_SA_ID = "ajencl3r601uh795nhl2"
YC_BUCKET = "ved-refined"

with DAG(
    dag_id="ved_dataproc_processing",
    schedule=None,
    start_date=datetime.datetime(2026, 6, 15),
    max_active_runs=1,
    catchup=False,
    tags=["data-processing", "pyspark", "ved"],
) as dag:

    create_spark_cluster = DataprocCreateClusterOperator(
        task_id="create_dataproc_cluster",
        cluster_name=f"tmp-ved-dp-{uuid.uuid4()}",
        cluster_description="Temporary Data Processing cluster for VED PySpark job",
        ssh_public_keys=YC_DP_SSH_PUBLIC_KEY,
        service_account_id=YC_DP_SA_ID,
        subnet_id=YC_DP_SUBNET_ID,
        s3_bucket=YC_BUCKET,
        zone=YC_DP_AZ,
        cluster_image_version="2.1",
        services=["YARN", "SPARK"],

        masternode_resource_preset="s3-c2-m8",
        masternode_disk_type="network-ssd",
        masternode_disk_size=20,

        computenode_resource_preset="s3-c2-m8",
        computenode_disk_type="network-ssd",
        computenode_disk_size=20,
        computenode_count=1,
        computenode_max_hosts_count=1,

        datanode_count=0,
    )

    run_pyspark_job = DataprocCreatePysparkJobOperator(
        task_id="run_vehicle_stats_job",
        main_python_file_uri=f"s3a://{YC_BUCKET}/scripts/vehicle_stats.py",
    )

    delete_spark_cluster = DataprocDeleteClusterOperator(
        task_id="delete_dataproc_cluster",
        trigger_rule=TriggerRule.ALL_DONE,
    )

    create_spark_cluster >> run_pyspark_job >> delete_spark_cluster