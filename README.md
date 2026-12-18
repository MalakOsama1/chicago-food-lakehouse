# Chicago Food Inspections: Spark Lakehouse Pipeline

Pipeline: CSV (raw) -> Parquet -> Bronze Delta -> Silver Delta -> Gold Delta.
Dataset: City of Chicago Food Inspections (not included in the repository).

## Environment
    Ubuntu, Java 17, Python 3.12
    python3 -m venv .venv && source .venv/bin/activate
    pip install pyspark==3.5.3 delta-spark==3.2.1 "numpy<2" "pandas<2.3" matplotlib

Versions are listed in requirements.txt. Spark settings are in src/common.py (local[4], 3 GB driver memory).

## Run order (from the project root)
    python src/00_download.py          # downloads the full dataset in pages to data/food_inspections.csv
    bash run_steps_2_3.sh              # steps 01 to 04: Parquet, query comparison, Bronze, Silver
    python src/05_delta_ops.py         # APPEND, MERGE, time travel, schema evolution, constraint
    python src/06_gold_kpis.py         # Gold tables, KPIs, analysis, charts
    python src/07_incremental_opt.py   # incremental batches, idempotent rerun, optimizations
    python src/08_pruning_rerun.py     # partition pruning rerun

All data and generated Parquet/Delta files go under data/, which is git-ignored.
Outputs of each run are saved in docs/, execution plans in docs/plans/, figures in report/figures/.
