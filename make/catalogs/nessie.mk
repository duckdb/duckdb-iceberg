NESSIE_ENV_FILE ?= scripts/envs/nessie.env
NESSIE_REVISION := d33d8fe635b9d9b9d1a0687009092ad4d2fcd629
NESSIE_PATCH := $(CURDIR)/.github/patches/nessie_docker_compose.patch
NESSIE_REPO = $(call catalog_repo_dir,nessie,$(NESSIE_REVISION),$(NESSIE_PATCH))
NESSIE_COMPOSE_DIR = $(NESSIE_REPO)/docker/catalog-auth-s3

.PHONY: nessie-clone nessie-repo-dir
nessie-repo-dir:
	@printf '%s\n' "$(NESSIE_REPO)"

nessie-clone:
	python3 scripts/clone_catalog.py "$(NESSIE_REPO)" https://github.com/projectnessie/nessie.git $(NESSIE_REVISION) "$(NESSIE_PATCH)"

nessie-stop:
	@echo "Stopping Nessie catalog..."
	$(call stop_catalog_compose,nessie,$(NESSIE_COMPOSE_DIR))

nessie-configure-auth:
	@echo "Allowing local HTTP OAuth for Nessie Keycloak realm..."
	(cd "$(NESSIE_COMPOSE_DIR)" && \
	docker compose exec -T keycloak /opt/keycloak/bin/kcadm.sh config credentials \
		--server http://localhost:8080 \
		--realm master \
		--user admin \
		--password admin && \
	docker compose exec -T keycloak /opt/keycloak/bin/kcadm.sh update realms/iceberg \
		-s sslRequired=NONE)

nessie: nessie-clone
	$(MAKE) nessie-stop
	$(call stop_active_catalog)
	@echo "Starting Nessie catalog..."
	(cd "$(NESSIE_COMPOSE_DIR)" && docker compose up -d)
	$(MAKE) nessie-configure-auth
	$(call set_active_catalog,nessie)

nessie-data-only:
	@echo "Setting up venv-spark4 and generating data..."
	python3 -m venv .venv-spark4 && \
	. .venv-spark4/bin/activate && \
	python3 -m pip install -r scripts/requirements.txt && \
	if [ -f "$(NESSIE_ENV_FILE)" ]; then echo "Loading env from $(NESSIE_ENV_FILE)"; set -a; . ./$(NESSIE_ENV_FILE); set +a; fi && \
	python3 -m pytest scripts/data_generators/test_generate_data.py $(if $(TEST),-k $(TEST)) -vv

nessie-data: nessie nessie-data-only
