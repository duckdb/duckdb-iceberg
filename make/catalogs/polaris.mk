POLARIS_ENV_FILE ?= scripts/envs/polaris.env
POLARIS_REVISION := c6a42c47007f1515308ff63cc3c4da392a2c7c7d
POLARIS_REPO = $(call catalog_repo_dir,polaris,$(POLARIS_REVISION))
POLARIS_COMPOSE_DIR = $(POLARIS_REPO)/site/content/guides/rustfs

.PHONY: polaris-clone polaris-repo-dir
polaris-repo-dir:
	@printf '%s\n' "$(POLARIS_REPO)"

polaris-clone:
	python3 scripts/clone_catalog.py "$(POLARIS_REPO)" https://github.com/apache/polaris.git $(POLARIS_REVISION)

polaris-stop:
	@echo "Stopping Polaris catalog..."
	$(call stop_catalog_compose,polaris,$(POLARIS_COMPOSE_DIR))

polaris: polaris-clone
	$(MAKE) polaris-stop
	$(call stop_active_catalog)
	@echo "Starting Polaris catalog..."
	(cd "$(POLARIS_COMPOSE_DIR)" && docker compose -f docker-compose.yml -f "$(CURDIR)/scripts/polaris-compose.override.yml" up -d)
	$(call set_active_catalog,polaris)

polaris-data: polaris
	@echo "Setting up venv-spark4 and generating data..."
	python3 -m venv .venv-spark4 && \
	. .venv-spark4/bin/activate && \
	python3 -m pip install -r scripts/requirements.txt && \
	if [ -f "$(POLARIS_ENV_FILE)" ]; then echo "Loading env from $(POLARIS_ENV_FILE)"; set -a; . ./$(POLARIS_ENV_FILE); set +a; fi && \
	python3 -m pytest scripts/data_generators/test_generate_data.py $(if $(TEST),-k $(TEST)) -vv
