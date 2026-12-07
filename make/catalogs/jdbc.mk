JDBC_TEST_BINARY ?= $(PROJ_DIR)build/release/test/unittest
JDBC_TEST_FILTER ?= test/sql/local/catalog_test_config_setup/catalog_agnostic/*

.PHONY: test_jdbc test_jdbc_release test_jdbc_debug test_jdbc_reldebug test_jdbc_relassert

test_jdbc_release test_jdbc_debug test_jdbc_reldebug test_jdbc_relassert:
	$(MAKE) test_jdbc JDBC_TEST_BINARY="$(PROJ_DIR)build/$(patsubst test_jdbc_%,%,$@)/test/unittest"

test_jdbc:
	@if [ "$(SKIP_TESTS)" = "1" ]; then \
		echo "JDBC catalog tests are skipped."; \
	else \
		"$(JDBC_TEST_BINARY)" "test/sql/local/jdbc_catalog/*" && \
		"$(JDBC_TEST_BINARY)" --test-config "$(PROJ_DIR)test/configs/jdbc.json" \
			"$(JDBC_TEST_FILTER)" "exclude:*.test_slow"; \
	fi
