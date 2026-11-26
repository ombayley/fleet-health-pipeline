.PHONY: up down data smoke run dbt show soda soda-marts test psql

EXEC = docker compose exec pipeline

up:  ## start Postgres + the pipeline container
	docker compose up -d --build

down:
	docker compose down

get-data:  ## download the raw dataset into data/raw/
	$(EXEC) python scripts/get_dataset.py

smoke:  ## check Spark can write to Postgres
	$(EXEC) python scripts/smoke_spark_postgres.py

run:  ## raw -> bronze -> silver -> Postgres
	$(EXEC) python -m fleet_health_pipeline.to_bronze
	$(EXEC) python -m fleet_health_pipeline.to_silver
	$(EXEC) python -m fleet_health_pipeline.to_postgres

dbt:  ## build + test the dbt models
	$(EXEC) dbt build --project-dir dbt

show:  ## preview a model or analysis: make show m=04_neighbour_drift [n=50]
	$(EXEC) dbt show --project-dir dbt --select $(m) --limit $(or $(n),20)

soda:  ## gate the load: checks on raw.readings (run before dbt)
	$(EXEC) soda scan -d fleet -c soda/configuration.yml soda/checks/readings.yml || [ $$? -eq 1 ]  # exit 1 = warnings only: report, don't block

soda-marts:  ## checks on the dbt marts (run after dbt)
	$(EXEC) soda scan -d fleet_analytics -c soda/configuration.yml soda/checks/marts.yml || [ $$? -eq 1 ]

test:
	$(EXEC) pytest -q

psql:
	docker compose exec postgres sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"'
