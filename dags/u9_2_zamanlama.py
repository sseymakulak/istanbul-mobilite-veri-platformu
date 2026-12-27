
"""Uygulama 2 | Her gece 03.10: zamanlama ve geçmiş haftanın çalıştırılması.

Zincir artık her gece kendiliğinden çalışmalı. Köprü ekibi 6-12 Şubat haftasının raporlarını da istiyor: geçmiş
haftanın yedi gecesi birer kez çalıştırılacak.

Görev: ① schedule satırına, zinciri her gece 03.10'da çalıştıran cron ifadesini yazın. ② GECE satırındaki sabit
tarihi, çalıştırmanın mantıksal tarihini veren Jinja şablonuyla değiştirin. Dosyayı kaydedin (Ctrl+S); sonra
arayüzden 6-12 Şubat için geriye dönük çalıştırma başlatın. Ayrıntılar oturumlar/09/OKU-BENI.md dosyasında.
"""
import os

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

KOK = os.environ["LAB_KOK"]

# ② Çalıştırmanın mantıksal tarihi
GECE = "{{ ds }}"

with DAG(
    dag_id="u9_2_zamanlama",
    # ① Her gece 03.10
    schedule="10 3 * * *",
    start_date=pendulum.datetime(2024, 2, 6, tz="Europe/Istanbul"),
    end_date=pendulum.datetime(2024, 2, 12, 23, 59, tz="Europe/Istanbul"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "cwd": KOK,
        "retries": 2,
        "retry_delay": pendulum.duration(seconds=15),
    },
):
    indir = BashOperator(task_id="indir", bash_command=f"bash gece/indir.sh {GECE}")
    arsiv = BashOperator(task_id="arsiv", bash_command=f"bash gece/arsiv.sh {GECE}")
    bronze = BashOperator(task_id="bronze", bash_command=f"bash gece/duckdb.sh gece/bronze.sql {GECE}")
    kalite = BashOperator(task_id="kalite", bash_command=f"bash gece/duckdb.sh gece/kalite.sql {GECE}",
                          retries=0)
    silver = BashOperator(task_id="silver", bash_command="dbt-core run --project-dir gece/dbt --select trafik_gece")

    indir >> [arsiv, bronze]
    bronze >> kalite >> silver
