# pipeline_controller.py
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

trigger_bronze = TriggerDagRunOperator(
    task_id='trigger_bronze',
    trigger_dag_id='2-bronze_ingestion',
    wait_for_completion=True,   # ← blocks until done
    poke_interval=30,
)

trigger_silver = TriggerDagRunOperator(
    task_id='trigger_silver',
    trigger_dag_id='3-silver_transformation',
    wait_for_completion=True,
)

trigger_gold = TriggerDagRunOperator(
    task_id='trigger_gold',
    trigger_dag_id='4-gold_aggregation',
    wait_for_completion=True,
)

trigger_bronze >> trigger_silver >> trigger_gold
