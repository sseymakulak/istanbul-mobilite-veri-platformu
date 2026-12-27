
"""Uygulama 1 | Gece zinciri bir DAG olarak.

Köprü bakım ekibi her sabah köprülerin önceki günkü saatlik trafiğini görmek istiyor. Veri trafik API'sinden
geliyor: API önceki günün ölçümlerini gece yarısından sonra, sayfa sayfa veriyor. Zincirin adımları bugüne kadar
elle ve sırayla çalıştırıldı. Bu dosya aynı adımları beş görevli bir DAG olarak tanımlıyor.

Adımların birbirine ihtiyacı: arsiv ve bronze indirilen sayfaları kullanır, kalite bronze'u okur, silver yalnızca
kalite onaylarsa kurulur. Birbirini beklemesi gerekmeyen görevler aynı anda başlamalı.

Görev: dosyanın sonundaki ① ve ② yorumlarının altına görevlerin sırasını yazın ve dosyayı kaydedin (Ctrl+S).
Sonra DAG'ı arayüzden tetikleyin. Ayrıntılar oturumlar/09/OKU-BENI.md dosyasında.
"""
import os

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

KOK = os.environ["LAB_KOK"]
GECE = "2024-02-06"

with DAG(
    dag_id="u9_1_zincir",
    schedule=None,
    default_args={"cwd": KOK},
):
    indir = BashOperator(task_id="indir", bash_command=f"bash gece/indir.sh {GECE}")
    arsiv = BashOperator(task_id="arsiv", bash_command=f"bash gece/arsiv.sh {GECE}")
    bronze = BashOperator(task_id="bronze", bash_command=f"bash gece/duckdb.sh gece/bronze.sql {GECE}")
    kalite = BashOperator(task_id="kalite", bash_command=f"bash gece/duckdb.sh gece/kalite.sql {GECE}")
    silver = BashOperator(task_id="silver", bash_command="dbt-core run --project-dir gece/dbt --select trafik_gece")

    # Görevlerin sırası.
    # ① indir'in ardından başlayacak görevler
    indir >> [arsiv, bronze]

    # ② bronze'un ardından çalışacak görevler
    bronze >> kalite >> silver
