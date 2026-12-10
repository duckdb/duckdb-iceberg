#include "common/iceberg_geography_type.hpp"

#include "common/iceberg_constants.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/geometry_crs.hpp"

namespace duckdb {

static constexpr IcebergEdgeAlgorithm EDGE_ALGORITHMS[] = {IcebergEdgeAlgorithm::SPHERICAL,
                                                           IcebergEdgeAlgorithm::VINCENTY, IcebergEdgeAlgorithm::THOMAS,
                                                           IcebergEdgeAlgorithm::ANDOYER, IcebergEdgeAlgorithm::KARNEY};

const char *IcebergGeographyType::AlgorithmName(IcebergEdgeAlgorithm algorithm) {
	switch (algorithm) {
	case IcebergEdgeAlgorithm::SPHERICAL:
		return "spherical";
	case IcebergEdgeAlgorithm::VINCENTY:
		return "vincenty";
	case IcebergEdgeAlgorithm::THOMAS:
		return "thomas";
	case IcebergEdgeAlgorithm::ANDOYER:
		return "andoyer";
	case IcebergEdgeAlgorithm::KARNEY:
		return "karney";
	default:
		throw InternalException("Unknown IcebergEdgeAlgorithm");
	}
}

//! DuckDB's CRS parser throws for text that starts like a WKT2 definition and is not one, e.g. NAD83(HARN Corrected)
static bool TryParseCRS(const string &crs, LogicalType &type) {
	try {
		type = LogicalType::GEOGRAPHY(crs);
	} catch (InvalidInputException &) {
		return false;
	}
	return true;
}

LogicalType IcebergGeographyType::Parse(const string &iceberg_type, IcebergEdgeAlgorithm &algorithm,
                                        string &catalog_crs) {
	// The grammar of Iceberg's reference implementation, matched against the whole string:
	// geography\s*(?:\(\s*([^,]*?)\s*(?:,\s*(\w*)\s*)?\))?
	static constexpr const char *TYPE_NAME = "geography";
	D_ASSERT(StringUtil::StartsWith(iceberg_type, TYPE_NAME));
	algorithm = IcebergEdgeAlgorithm::SPHERICAL;
	catalog_crs.clear();

	idx_t pos = strlen(TYPE_NAME);
	while (pos < iceberg_type.size() && StringUtil::CharacterIsSpace(iceberg_type[pos])) {
		pos++;
	}
	if (pos == iceberg_type.size()) {
		// An omitted Iceberg CRS means OGC:CRS84, not DuckDB's unspecified CRS.
		return LogicalType::GEOGRAPHY(IcebergConstants::DefaultGeometryCRS);
	}
	if (iceberg_type[pos] != '(' || iceberg_type.back() != ')') {
		throw InvalidConfigurationException("Invalid geography type format: %s", iceberg_type);
	}
	auto parameters = iceberg_type.substr(pos + 1, iceberg_type.size() - pos - 2);

	// The CRS runs up to the first comma, the algorithm is what follows it
	auto comma = parameters.find(',');
	auto crs = parameters.substr(0, comma);
	StringUtil::Trim(crs);
	if (crs.empty()) {
		throw InvalidConfigurationException("Invalid geography type format: %s", iceberg_type);
	}
	if (comma != string::npos) {
		auto algorithm_name = parameters.substr(comma + 1);
		StringUtil::Trim(algorithm_name);
		bool found = false;
		for (auto candidate : EDGE_ALGORITHMS) {
			if (StringUtil::CIEquals(algorithm_name, AlgorithmName(candidate))) {
				algorithm = candidate;
				found = true;
				break;
			}
		}
		if (!found) {
			throw InvalidConfigurationException("Unknown Iceberg geography edge-interpolation algorithm: %s",
			                                    algorithm_name);
		}
	}
	// DuckDB compares CRS names exactly, but a catalog may spell one in any letter case: as for geometry, use DuckDB's
	// spelling for the CRSs it ships
	string duckdb_spelling = crs;
	for (auto duckdb_crs : IcebergConstants::DuckDBCoordinateSystems) {
		if (StringUtil::CIEquals(crs, duckdb_crs)) {
			duckdb_spelling = duckdb_crs;
			break;
		}
	}
	LogicalType type;
	if (!TryParseCRS(duckdb_spelling, type)) {
		// Iceberg takes any string as a CRS. The table still loads, and can be described, altered and dropped: the
		// column has no CRS in DuckDB, and the field keeps the one it has.
		// FIXME: a data file that carries such a CRS in its Parquet footer cannot be scanned. DuckDB's Parquet reader
		// parses the CRS of every geography column when it opens a file, and throws the same error.
		catalog_crs = crs;
		return LogicalType::GEOGRAPHY();
	}
	// DuckDB names the CRS in its own letter case, or by the name inside a full definition. The field keeps the text
	// the catalog has, so that writing the schema back does not change it.
	if (GeoType::GetCRS(type).GetIdentifier() != crs) {
		catalog_crs = crs;
	}
	return type;
}

string IcebergGeographyType::ToIcebergType(const LogicalType &type, IcebergEdgeAlgorithm algorithm,
                                           const string &catalog_crs) {
	D_ASSERT(type.id() == LogicalTypeId::GEOGRAPHY);
	if (!catalog_crs.empty()) {
		return StringUtil::Format("geography(%s, %s)", catalog_crs, AlgorithmName(algorithm));
	}
	// A GEOGRAPHY without a CRS gets Iceberg's default CRS
	const string crs =
	    GeoType::HasCRS(type) ? GeoType::GetCRS(type).GetIdentifier() : IcebergConstants::DefaultGeometryCRS;
	if (crs.find(',') != string::npos) {
		// The CRS of a geography type string runs up to its first comma
		throw InvalidInputException(
		    "CRS \"%s\" cannot be declared for an Iceberg geography column: its identifier has a comma", crs);
	}
	LogicalType read_back;
	if (!TryParseCRS(crs, read_back)) {
		// The field would come back without this CRS, as a column that takes no data files
		throw InvalidInputException("CRS \"%s\" cannot be declared for an Iceberg geography column: DuckDB cannot "
		                            "read this identifier back as a CRS",
		                            crs);
	}
	return StringUtil::Format("geography(%s, %s)", crs, AlgorithmName(algorithm));
}

} // namespace duckdb
