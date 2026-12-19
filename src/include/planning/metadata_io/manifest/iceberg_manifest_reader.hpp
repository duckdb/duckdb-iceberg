#pragma once

#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/unique_ptr.hpp"

namespace duckdb {

class AvroFileReader;
class AvroScan;

namespace manifest_file {

//! Publish one physical chunk per step, in order across workers sharing an AvroScan.
class ManifestReader {
public:
	explicit ManifestReader(AvroScan &scan);
	~ManifestReader();

	void Read();
	bool Finished() const {
		return finished;
	}

private:
	AvroScan &scan;
	unique_ptr<AvroFileReader> reader;
	optional_idx current_batch;
	bool finished = false;
};

} // namespace manifest_file
} // namespace duckdb
