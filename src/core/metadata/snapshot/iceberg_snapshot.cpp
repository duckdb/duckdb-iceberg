#include "core/metadata/snapshot/iceberg_snapshot.hpp"

#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/operator/add.hpp"
#include "duckdb/common/operator/subtract.hpp"

#include "core/metadata/iceberg_table_metadata.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "catalog/catalog_entry/table/iceberg_table.hpp"
#include "common/iceberg_utils.hpp"

namespace duckdb {

int64_t IcebergSnapshot::NewSnapshotId() {
	auto random_number = UUID::GenerateRandomUUID().upper;
	if (random_number < 0) {
		// Flip the sign bit using XOR with 1LL shifted left 63 bits
		random_number ^= (1LL << 63);
	}
	return random_number;
}

int64_t IcebergSnapshot::NextSequenceNumber(int64_t last_sequence_number) {
	int64_t next;
	if (last_sequence_number < 0 || !TryAddOperator::Operation(last_sequence_number, int64_t(1), next)) {
		throw InvalidConfigurationException("Iceberg sequence number exceeds the nonnegative BIGINT range");
	}
	return next;
}

int32_t IcebergSnapshot::GetSchemaId() const {
	if (!schema_id) {
		throw InvalidConfigurationException(
		    "Snapshot %s doesn't record its 'schema-id', so the schema it was written with is unknown",
		    std::to_string(snapshot_id));
	}
	return *schema_id;
}

} // namespace duckdb
