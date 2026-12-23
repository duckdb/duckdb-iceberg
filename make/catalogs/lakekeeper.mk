LAKEKEEPER_ENV_FILE ?= scripts/envs/lakekeeper.env
LAKEKEEPER_REVISION := 0648c99789dbaf42c23a45753f53f67db38fddd2
LAKEKEEPER_PATCH := $(CURDIR)/.github/patches/lakekeeper_docker_compose.patch
LAKEKEEPER_REPO = $(call catalog_repo_dir,lakekeeper,$(LAKEKEEPER_REVISION),$(LAKEKEEPER_PATCH))
LAKEKEEPER_COMPOSE_DIR = $(LAKEKEEPER_REPO)/examples/access-control-simple
LAKEKEEPER_SPARK_LOCAL_DIR ?= /home/jovyan/.spark-local
# v0.14.1 persists removal of the last snapshot reference (lakekeeper/lakekeeper#2117).
LAKEKEEPER_IMAGE ?= quay.io/lakekeeper/catalog:v0.14.1
# 03-01-Spark.ipynb creates my_namespace.my_table, which the Lakekeeper tests read. Its Spark session downloads the
# Iceberg runtime and AWS bundle from Maven Central (spark.jars.packages) in every run, so a transient Maven failure
# ("unresolved dependency ... not found") fails the whole setup. The notebook is idempotent (CREATE NAMESPACE IF NOT
# EXISTS, createOrReplace), so it is retried; the jars already downloaded stay in the container's Ivy cache.
LAKEKEEPER_SPARK_ATTEMPTS ?= 3

.PHONY: lakekeeper-clone lakekeeper-repo-dir
lakekeeper-repo-dir:
	@printf '%s\n' "$(LAKEKEEPER_REPO)"

lakekeeper-clone:
	python3 scripts/clone_catalog.py "$(LAKEKEEPER_REPO)" https://github.com/lakekeeper/lakekeeper.git $(LAKEKEEPER_REVISION) "$(LAKEKEEPER_PATCH)"

lakekeeper-stop:
	@echo "Stopping Lakekeeper catalog..."
	$(call stop_catalog_compose,lakekeeper,$(LAKEKEEPER_COMPOSE_DIR))

lakekeeper-configure-auth:
	@echo "Allowing local HTTP OAuth for Lakekeeper Keycloak realm..."
	(cd "$(LAKEKEEPER_COMPOSE_DIR)" && \
	docker compose exec -T keycloak /opt/keycloak/bin/kcadm.sh config credentials \
		--server http://localhost:8080 \
		--realm master \
		--user admin \
		--password admin && \
	docker compose exec -T keycloak /opt/keycloak/bin/kcadm.sh update realms/iceberg \
		-s sslRequired=NONE)

lakekeeper: lakekeeper-clone
	$(MAKE) lakekeeper-stop
	$(call stop_active_catalog)
	@echo "Starting Lakekeeper catalog..."
	@grep -q '127.0.0.1 silo' /etc/hosts || (echo "Adding silo host entry..." && echo "127.0.0.1 silo" | sudo tee -a /etc/hosts)
	(cd "$(LAKEKEEPER_COMPOSE_DIR)" && LAKEKEEPER_TEST__SERVER_IMAGE=$(LAKEKEEPER_IMAGE) docker compose up -d)
	$(MAKE) lakekeeper-configure-auth
	@echo "Bootstrapping Lakekeeper..."
	cd "$(LAKEKEEPER_COMPOSE_DIR)" && \
	docker compose run --rm --no-deps \
		-e 'PYSPARK_SUBMIT_ARGS=--repositories $(shell cat "$(PROJ_DIR)scripts/data_generators/maven-central-mirror.txt") pyspark-shell' \
		-e SPARK_LOCAL_DIRS='$(LAKEKEEPER_SPARK_LOCAL_DIR)' \
		jupyter bash -lc '\
			rm -rf "$$SPARK_LOCAL_DIRS" /tmp/blockmgr-* /tmp/spark-* && \
			mkdir -p "$$SPARK_LOCAL_DIRS" && \
			jupyter nbconvert --to notebook --execute --output-dir=/tmp /home/jovyan/examples/01-Bootstrap.ipynb && \
			jupyter nbconvert --to notebook --execute --output-dir=/tmp /home/jovyan/examples/02-Create-Warehouse.ipynb && \
			for attempt in $$(seq 1 $(LAKEKEEPER_SPARK_ATTEMPTS)); do \
				rm -rf "$$SPARK_LOCAL_DIRS" /tmp/blockmgr-* /tmp/spark-* && \
				mkdir -p "$$SPARK_LOCAL_DIRS" && \
				jupyter nbconvert --to notebook --execute --output-dir=/tmp /home/jovyan/examples/03-01-Spark.ipynb && \
				exit 0; \
				echo "03-01-Spark.ipynb failed (attempt $$attempt of $(LAKEKEEPER_SPARK_ATTEMPTS))"; \
				[ "$$attempt" -lt $(LAKEKEEPER_SPARK_ATTEMPTS) ] && sleep 30; \
			done; \
			exit 1'
	$(call set_active_catalog,lakekeeper)

lakekeeper-data: lakekeeper
	@echo "Setting up venv-spark4 and generating data..."
	python3 -m venv .venv-spark4 && \
	. .venv-spark4/bin/activate && \
	python3 -m pip install -r scripts/requirements.txt && \
	python3 -m pytest scripts/data_generators/test_generate_data.py $(if $(TEST),-k $(TEST)) -vv
