ACTIVE_CATALOG_FILE := .catalogs/.active_catalog
CATALOG_REPOS_DIR ?= $(HOME)/.duckdb-iceberg/catalogs

# Worktrees with the same upstream revision and Compose patch share a checkout.
catalog_repo_dir = $(CATALOG_REPOS_DIR)/$(1)/$(2)$(if $(3),-$(shell git hash-object "$(3)"))

# The active catalog may have been started from a previous pin or a legacy .catalogs checkout.
# Compose can stop that project by name even when the current checkout does not exist.
define stop_catalog_compose
	@compose_dir="$(2)"; \
	if [ -d "$$compose_dir" ]; then \
		cd "$$compose_dir" && docker compose down -v; \
	elif [ -f "$(ACTIVE_CATALOG_FILE)" ] && [ "$$(cat "$(ACTIVE_CATALOG_FILE)")" = "$(1)" ]; then \
		docker compose -p "$${COMPOSE_PROJECT_NAME:-$${compose_dir##*/}}" down -v; \
	fi
endef

# Stops whatever catalog is currently marked as active
define stop_active_catalog
	@if [ -f "$(ACTIVE_CATALOG_FILE)" ]; then \
		active=$$(cat $(ACTIVE_CATALOG_FILE)); \
		echo "Stopping active catalog: $$active"; \
		$(MAKE) $${active}-stop; \
	fi
	@rm -f $(ACTIVE_CATALOG_FILE)
endef

# Usage: $(call set_active_catalog,<name>)
define set_active_catalog
	@mkdir -p $(dir $(ACTIVE_CATALOG_FILE))
	@echo "$(1)" > $(ACTIVE_CATALOG_FILE)
endef
