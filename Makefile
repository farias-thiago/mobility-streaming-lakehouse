COMPOSE = docker compose --env-file .env -f docker/compose.yaml
COMPOSE_AWS = docker compose --env-file .env --env-file terraform/runner.env -f docker/compose.yaml -f docker/compose.aws.yaml

.PHONY: up up-query up-airflow up-lineage up-obs up-aws down ps logs bucket smoke

.env:
	cp .env.example .env
	perl -pi -e "s/change-me-local-only/$$(openssl rand -hex 16)/" .env

up: .env  ## build and start the core (Redpanda, S3, Iceberg catalog, Flink), then create the warehouse bucket
	$(COMPOSE) up -d --build --wait
	$(MAKE) bucket

up-aws:  ## AWS mode: Flink writes Iceberg to S3 + Glue (terraform apply first); run jobs with MOBILITY_CATALOG=aws
	$(COMPOSE_AWS) up -d --wait jobmanager taskmanager
	$(COMPOSE_AWS) --profile query up -d trino

up-query:  ## Trino (needed for DDL, checks and the report)
	$(COMPOSE) --profile query up -d --wait trino

up-airflow:  ## Airflow with the DAGs in airflow/dags (UI on :8088)
	$(COMPOSE) --profile orchestration up -d --build --wait airflow

up-lineage:  ## Marquez for OpenLineage (UI on :3001); its database lives in the catalog Postgres
	$(COMPOSE) exec -T catalog-db sh -c "psql -U iceberg -tAc \"SELECT 1 FROM pg_database WHERE datname='marquez'\" | grep -q 1 \
	  || psql -U iceberg -c 'CREATE DATABASE marquez'"
	$(COMPOSE) --profile lineage up -d marquez marquez-web

up-obs:
	$(COMPOSE) --profile observability up -d --wait prometheus grafana

down:  ## stop everything, profiles included (volumes kept)
	$(COMPOSE) --profile query --profile orchestration --profile lineage --profile observability down

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f --tail=100

bucket:  ## create the warehouse bucket if it is not there yet
	$(COMPOSE) exec -T seaweedfs sh -c 'echo s3.bucket.list | weed shell -master=localhost:9333 | grep -qw warehouse \
	  || echo "s3.bucket.create -name warehouse" | weed shell -master=localhost:9333 >/dev/null'

smoke:  ## Flink writes a row to Iceberg through the REST catalog, Trino reads it back
	scripts/smoke.sh
