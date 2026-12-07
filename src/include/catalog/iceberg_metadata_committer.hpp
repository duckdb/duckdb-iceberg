#pragma once

#include "duckdb/common/file_system.hpp"
#include "duckdb/common/json_document.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/vector.hpp"

#include "catalog/rest/api/iceberg_create_table_request.hpp"
#include "rest_catalog/objects/create_view_request.hpp"
#include "rest_catalog/objects/table_metadata.hpp"
#include "rest_catalog/objects/table_requirement.hpp"
#include "rest_catalog/objects/table_update.hpp"
#include "rest_catalog/objects/view_metadata.hpp"
#include "rest_catalog/objects/view_requirement.hpp"
#include "rest_catalog/objects/view_update.hpp"

namespace duckdb {

struct ParsedTableMetadata {
	rest_api_objects::TableMetadata metadata;
	//! Original raw JSON document (if parsed from an existing file) for round-trip preservation of unknown keys.
	unique_ptr<JSONDocument> raw_doc;
	//! Metadata file location this document was loaded from (empty if newly initialized).
	string metadata_location;
};

struct ParsedViewMetadata {
	rest_api_objects::ViewMetadata metadata;
	unique_ptr<JSONDocument> raw_doc;
	string metadata_location;
};

struct RequirementCheckResult {
	bool ok = true;
	string error_type;
	string error_message;

	static RequirementCheckResult Success() {
		return {true, "", ""};
	}
	static RequirementCheckResult Failure(string type, string message) {
		return {false, std::move(type), std::move(message)};
	}
};

struct TableCommitPlan {
	rest_api_objects::TableMetadata new_metadata;
	string new_metadata_json;
	string new_metadata_location;
	string compression_codec = "none";
	//! Pruned metadata-log file paths to delete best-effort after commit succeeds
	//! (populated only when write.metadata.delete-after-commit.enabled is 'true').
	vector<string> pruned_metadata_files;
};

struct ViewCommitPlan {
	rest_api_objects::ViewMetadata new_metadata;
	string new_metadata_json;
	string new_metadata_location;
	string compression_codec = "none";
};

//! Standalone, backend-agnostic Iceberg metadata committer.
//! Validates TableRequirement/ViewRequirement, applies TableUpdate/ViewUpdate,
//! preserves unknown top-level JSON keys on round-trip, handles metadata-log pruning
//! and gzip compression, and writes spec-compliant metadata JSON files.
class IcebergMetadataCommitter {
public:
	static constexpr int32_t DEFAULT_PREVIOUS_VERSIONS_MAX = 100;
	static constexpr int32_t INITIAL_PARTITION_FIELD_ID_START = 999;

	//===--------------------------------------------------------------------===//
	// Parsing & Reading
	//===--------------------------------------------------------------------===//
	static ParsedTableMetadata ParseTableMetadata(const string &json_content, const string &metadata_location = "");
	static ParsedTableMetadata ReadTableMetadata(FileSystem &fs, const string &metadata_location);

	static ParsedViewMetadata ParseViewMetadata(const string &json_content, const string &metadata_location = "");
	static ParsedViewMetadata ReadViewMetadata(FileSystem &fs, const string &metadata_location);

	//===--------------------------------------------------------------------===//
	// Requirement Validation
	//===--------------------------------------------------------------------===//
	static RequirementCheckResult CheckTableRequirements(const optional<rest_api_objects::TableMetadata> &current,
	                                                     const vector<rest_api_objects::TableRequirement> &requirements);
	static RequirementCheckResult CheckViewRequirements(const optional<rest_api_objects::ViewMetadata> &current,
	                                                    const vector<rest_api_objects::ViewRequirement> &requirements);

	//===--------------------------------------------------------------------===//
	// Initialization & Update Application
	//===--------------------------------------------------------------------===//
	static rest_api_objects::TableMetadata InitializeTableMetadata(const IcebergCreateTableRequest &request,
	                                                               const string &resolved_location, int64_t now_ms);
	static rest_api_objects::ViewMetadata InitializeViewMetadata(const rest_api_objects::CreateViewRequest &request,
	                                                             const string &resolved_location, int64_t now_ms);

	static TableCommitPlan ApplyTableUpdates(const optional<ParsedTableMetadata> &current,
	                                         const vector<rest_api_objects::TableUpdate> &updates, int64_t now_ms);
	static ViewCommitPlan ApplyViewUpdates(const optional<ParsedViewMetadata> &current,
	                                       const vector<rest_api_objects::ViewUpdate> &updates, int64_t now_ms);

	//===--------------------------------------------------------------------===//
	// Serialization & File I/O
	//===--------------------------------------------------------------------===//
	static string SerializeTableMetadata(const rest_api_objects::TableMetadata &metadata,
	                                     optional_ptr<const JSONDocument> original_doc = nullptr);
	static string SerializeViewMetadata(const rest_api_objects::ViewMetadata &metadata,
	                                    optional_ptr<const JSONDocument> original_doc = nullptr);

	//! Build `<location>/metadata/<5-digit-version>-<uuid>[.gz].metadata.json`.
	static string BuildMetadataFilePath(const string &table_location, int32_t version, const string &compression_codec);
	//! Parse the integer version prefix from an existing metadata location, returning -1 if not parseable.
	static int32_t ExtractMetadataVersion(const string &metadata_location);
	//! Resolve and validate `write.metadata.compression-codec` ("none" or "gzip").
	static string ResolveCompressionCodec(const optional<case_insensitive_map_t<string>> &properties);

	//! Write metadata JSON (plain or gzip) to `path` via DuckDB FileSystem.
	//! Uses temp-file + atomic rename on local filesystems and direct write on remote object stores.
	static void WriteMetadataFile(FileSystem &fs, const string &path, const string &json_content,
	                              const string &compression_codec = "none");

	//! Recursive max field ID helper across struct/list/map nested types.
	static int32_t MaxFieldIdInSchema(const rest_api_objects::Schema &schema);
	//! Max partition field ID across a PartitionSpec (returns INITIAL_PARTITION_FIELD_ID_START if empty).
	static int32_t MaxPartitionFieldIdInSpec(const rest_api_objects::PartitionSpec &spec);
};

} // namespace duckdb
