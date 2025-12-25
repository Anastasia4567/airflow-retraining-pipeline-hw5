import json
import os
from datetime import datetime
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.trigger_rule import TriggerRule


MODEL_VERSION = os.getenv("MODEL_VERSION", "v1.0.0")
METRIC_THRESHOLD = float(os.getenv("METRIC_THRESHOLD", "0.80"))

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")


def fetch_data():
    print("Данные собраны")


def train_model():
    print("Модель обучена")


def evaluate_model(ti):
    """
    Метрика качества управляется через env, чтобы показать условный деплой.
    Пример: EVAL_METRIC_VALUE=0.85
    """
    metric_value = float(os.getenv("EVAL_METRIC_VALUE", "0.85"))
    print(f"Метрика качества: {metric_value}")
    ti.xcom_push(key="quality_metric", value=metric_value)


def choose_deploy(ti):
    metric_value = ti.xcom_pull(task_ids="evaluate_model", key="quality_metric")
    if metric_value is None:
        raise ValueError("Метрика не найдена в XCom")

    metric_value = float(metric_value)
    if metric_value >= METRIC_THRESHOLD:
        print("Метрика в норме, деплой разрешён")
        return "deploy_model"

    print("Метрика ниже порога, деплой запрещён")
    return "skip_deploy"


def deploy_model():
    print("Модель выведена в продакшен")
    print(f"Версия модели: {MODEL_VERSION}")


def send_telegram_message(ti, dag=None, run_id=None):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        raise ValueError("Нужны TELEGRAM_BOT_TOKEN и TELEGRAM_CHAT_ID в переменных окружения")

    metric_value = ti.xcom_pull(task_ids="evaluate_model", key="quality_metric")
    text = (
        "Новая модель в продакшене\n"
        f"Версия: {MODEL_VERSION}\n"
        f"Метрика: {metric_value}\n"
        f"DAG: {dag.dag_id if dag else 'unknown'}\n"
        f"Run: {run_id if run_id else 'unknown'}"
    )

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = urlencode({"chat_id": TELEGRAM_CHAT_ID, "text": text}).encode("utf-8")

    req = Request(url, data=payload, method="POST")
    with urlopen(req, timeout=15) as resp:
        body = resp.read().decode("utf-8")
        data = json.loads(body)

    if not data.get("ok"):
        raise RuntimeError(f"Telegram API error: {data}")

    print("Уведомление отправлено в Telegram")


default_args = {"retries": 0}

with DAG(
    dag_id="ml_retrain_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    tags=["ml", "retrain"],
) as dag:
    task_fetch_data = PythonOperator(task_id="fetch_data", python_callable=fetch_data)
    task_train = PythonOperator(task_id="train_model", python_callable=train_model)
    task_evaluate = PythonOperator(task_id="evaluate_model", python_callable=evaluate_model)

    task_branch = BranchPythonOperator(
        task_id="check_metrics_and_choose_path",
        python_callable=choose_deploy,
    )

    task_deploy = PythonOperator(task_id="deploy_model", python_callable=deploy_model)
    task_notify = PythonOperator(task_id="notify_success", python_callable=send_telegram_message)

    task_skip = EmptyOperator(task_id="skip_deploy")

    task_end = EmptyOperator(
        task_id="end",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    task_fetch_data.set_downstream(task_train)
    task_train.set_downstream(task_evaluate)
    task_evaluate.set_downstream(task_branch)

    task_branch.set_downstream(task_deploy)
    task_branch.set_downstream(task_skip)

    task_deploy.set_downstream(task_notify)
    task_notify.set_downstream(task_end)

    task_skip.set_downstream(task_end)
