set -eo pipefail
cd ~/chicago-food-lakehouse
source .venv/bin/activate
rm -rf data/parquet data/parquet_cmp data/delta
python -u src/01_csv_to_parquet.py 2>&1 | tee docs/step2a_output.txt
python -u src/02_query_compare.py 2>&1 | tee docs/step2b_output.txt
python -u src/03_bronze.py 2>&1 | tee docs/step3a_output.txt
python -u src/04_silver.py 2>&1 | tee docs/step3b_output.txt
echo ALL_DONE
