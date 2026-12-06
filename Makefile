.PHONY: install test test-e2e test-databricks what-if db-validate db-deploy db-run fixtures local-synthetic sql-synthetic ingest-local local deploy run results teardown

install:            ## Python deps for local development
	pip install -r requirements-dev.txt

test:               ## fast unit tests
	python -m pytest -m "not e2e"

test-e2e:           ## full pipeline on synthetic data (~2 min)
	python -m pytest -m e2e

test-databricks:    ## Databricks code path over local Spark Connect (needs pyspark[connect]>=4, mlflow)
	OF_SPARK_REMOTE="local[2]" python -m pytest -m connect

db-validate:        ## Databricks bundle (TARGET=free|full)
	databricks bundle validate -t $${TARGET:-free}

db-deploy:
	databricks bundle deploy -t $${TARGET:-free}

db-run:
	databricks bundle run -t $${TARGET:-free} storm_outage_pipeline

fixtures:           ## synthetic raw files (incl. GRIB2) for a quick local run
	python tests/make_fixtures.py data_synthetic 2017 2019 12 14

local-synthetic: fixtures
	scripts/run_local.sh data_synthetic --years 2017-2019 --start_date 2017-01-01 --train_end_year 2017 \
	  --valid_years 2018 --test_years 2019 --hrrr_base data_synthetic/hrrr --hrrr_last_fh 14 \
	  --gbt_max_iter 15 --events "$$(cat data_synthetic/events.txt)"

sql-synthetic:
	python scripts/query_local.py data_synthetic all

ingest-local:       ## real data to ./data (EAGLE-I 2021-2024 + GHCN yearly files; HRRR is read remotely)
	python jobs/ingest_raw.py --data_root data --years 2021-2024 --with_ghcn yes

local:              ## real data, local run 2021-2024 (HRRR step reads an estimated 0.2-0.3 TB over the network)
	scripts/run_local.sh data --years 2021-2024 --start_date 2021-01-01 --train_end_year 2021 \
	  --valid_years 2022 --test_years 2023,2024

what-if:            ## crew allocation with your own assumptions, e.g. ARGS="--crews 80 --crew-cost 12000"
	python scripts/what_if.py data $$ARGS

deploy:             ## create AWS resources (terraform)
	scripts/deploy.sh

run:                ## run the pipeline on AWS and fetch the results
	scripts/run_pipeline.sh

results:
	python scripts/make_results_md.py reports/summary.json > reports/RESULTS.md

teardown:           ## delete all AWS resources and data
	scripts/teardown.sh
