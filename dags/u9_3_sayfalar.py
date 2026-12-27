"""Uygulama 3 | Sayfa sayfa indirme: dinamik görevler ve yeniden deneme.

API'nin sayfa sayısı geceden geceye değişiyor: 6 Şubat gecesi 3 sayfa,
sonraki geceler 4 sayfa. Uygulama 2'de bütün sayfaları tek bir görev
sırayla indirdi. 9 Şubat gecesi 3. sayfa hata verince görev yeniden
denendi ve dört sayfa baştan indi. 12 Şubat gecesi 4. sayfa üç
denemede de inmedi ve zincir durdu.

Görev:
1. Her sayfayı ayrı bir görev indirecek biçimde değiştirin.
2. Sayfa listesini sayfalar görevi verir.
3. 9-12 Şubat için geriye dönük çalıştırma başlatın.
"""

import json
import math
import os
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Asset, task

KOK = os.environ["LAB_KOK"]
GECE = "{{ ds }}"

API = Path(KOK, "oturumlar/09/api")
SILVER = Asset("lake.silver.trafik_gece")


with DAG(
    dag_id="u9_3_sayfalar",
    schedule="10 3 * * *",
    start_date=pendulum.datetime(
        2024, 2, 6, tz="Europe/Istanbul"
    ),
    end_date=pendulum.datetime(
        2024, 2, 12, 23, 59, tz="Europe/Istanbul"
    ),
    catchup=False,
    max_active_runs=1,
    default_args={
        "cwd": KOK,
        "retries": 2,
        "retry_delay": pendulum.duration(seconds=15),
    },
):

    @task
    def sayfalar(ds=None):
        """İlk sayfanın total ve limit alanlarından sayfa listesini üretir."""

        ilk = json.loads(
            (API / f"{ds}_sayfa1.json").read_text(
                encoding="utf-8"
            )
        )["result"]

        return list(
            range(
                1,
                math.ceil(ilk["total"] / ilk["limit"]) + 1
            )
        )

    @task.bash
    def sayfa_indir(sayfa):
        """Tek bir API sayfasını indirir."""

        return f"bash gece/indir.sh {GECE} {sayfa}"

    arsiv = BashOperator(
        task_id="arsiv",
        bash_command=f"bash gece/arsiv.sh {GECE}",
    )

    bronze = BashOperator(
        task_id="bronze",
        bash_command=f"bash gece/duckdb.sh gece/bronze.sql {GECE}",
    )

    kalite = BashOperator(
        task_id="kalite",
        bash_command=f"bash gece/duckdb.sh gece/kalite.sql {GECE}",
        retries=0,
    )

    silver = BashOperator(
        task_id="silver",
        bash_command="dbt-core run --project-dir gece/dbt --select trafik_gece",
        outlets=[SILVER],
    )

    # Her sayfa için ayrı görev oluşturulur.
    indir = sayfa_indir.expand(sayfa=sayfalar())

    # İndirme tamamlandıktan sonra arşivleme ve Bronze çalışır.
    indir >> [arsiv, bronze]

    # Bronze -> Kalite -> Silver
    bronze >> kalite >> silver