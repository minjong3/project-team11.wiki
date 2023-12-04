```from airflow import DAG

from airflow.providers.amazon.aws.operators.emr import EmrAddStepsOperator
from airflow.providers.amazon.aws.operators.emr import (
    EmrCreateJobFlowOperator,
)
from airflow.providers.amazon.aws.sensors.emr import EmrStepSensor

from airflow.utils.dates import days_ago
from datetime import timedelta
from datetime import datetime

DAG_ID = "my_emr_dag"

DEFAULT_ARGS = {
    "owner": "airflow",
    "depends_on_past": False,
    "email": ["hoplk4153@naver.com"],
    "email_on_failure": False,
    "email_on_retry": False,
}

SPARK_STEPS = [
    {
        "Name": "partition",
        "ActionOnFailure": "CONTINUE",
        "HadoopJarStep": {
            "Jar": "command-runner.jar",
            "Args": [
                "spark-submit",
                "--deploy-mode",
                "cluster",
                "s3://11team-hm/scripts/pyspark/emr_parition_articles.py",
                "--data_source",
                "s3a://11team-hm/test/sample/subset_articles.csv",
                "--output_uri",
                "s3a://11team-hm/test/test_mj/"
            ],
        },
    }
]


JOB_FLOW_OVERRIDES = {
    "Name": "11team-hm",
    "LogUri": "s3://11team-hm/logs/emr",
    "ReleaseLabel": "emr-6.15.0",
    "Applications": [
        {"Name": "Spark"},
        {"Name": "Hadoop"},
        {"Name": "Hive"},
        {"Name": "JupyterEnterpriseGateway"},
        {"Name": "Livy"},
    ],
    "Instances": {
        "InstanceGroups": [
            {
                "Name": "Master nodes",
                "Market": "ON_DEMAND",
                "InstanceRole": "MASTER",
                "InstanceType": "c5.xlarge",
                "InstanceCount": 1,
            },
            {
                "Name": "Slave nodes",
                "Market": "ON_DEMAND",
                "InstanceRole": "CORE",
                "InstanceType": "c6g.xlarge",
                "InstanceCount": 1,                
            },
            {
                "Name": "Task nodes",
                "Market": "ON_DEMAND",
                "InstanceRole": "TASK",
                "InstanceType": "c6g.xlarge",
                "InstanceCount": 2,                
            },            
            
        ],
        "KeepJobFlowAliveWhenNoSteps": False,
        "TerminationProtected": False,
        "Ec2KeyName": "11team-hm",
        "Ec2SubnetId": "subnet-0257b07486cebdb95",
        'EmrManagedMasterSecurityGroup': 'sg-029a91313837deca3',
        'EmrManagedSlaveSecurityGroup': 'sg-029a91313837deca3',
    },
    "VisibleToAllUsers": True,
    "JobFlowRole": "AmazonEMR-InstanceProfile-20231126T145755",
    "ServiceRole": "EMR_DefaultRole",
}

with DAG(
    dag_id=DAG_ID,
    default_args=DEFAULT_ARGS,
    dagrun_timeout=timedelta(hours=2),
    start_date = datetime.utcnow(),
    schedule_interval=None,
    tags=["emr"],
) as dag:
    cluster_creator = EmrCreateJobFlowOperator(
        task_id="create_job_flow",
        job_flow_overrides=JOB_FLOW_OVERRIDES,
        aws_conn_id="aws_default",
        region_name="ap-northeast-2",
    )

    step_adder = EmrAddStepsOperator(
        task_id="add_steps",
        job_flow_id="{{ task_instance.xcom_pull(task_ids='create_job_flow', key='return_value') }}",
        aws_conn_id="aws_default",
        steps=SPARK_STEPS,
    )

    # add_steps 라는 이전 task의 결과를 대기하고 완료되면 다음 단계로 진행한다는 내용이랍니다.
    # step_checker = EmrStepSensor(
    #     task_id="watch_step",
    #     job_flow_id="{{ task_instance.xcom_pull('create_job_flow', key='return_value') }}",
    #     step_id="{{ task_instance.xcom_pull(task_ids='add_steps', key='return_value')[0] }}",
    #     aws_conn_id="aws_default",
    # )
    cluster_creator >> step_adder  # 클러스터 생성 후 단계 추가```