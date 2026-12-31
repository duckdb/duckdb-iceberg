#include "core/metadata/puffin/iceberg_theta_sketch.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/string_type.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"

#include <DataSketches/theta_sketch.hpp>
#include <DataSketches/theta_union.hpp>

namespace duckdb {

namespace {

//! The defaults of the DataSketches library, which the blob type prescribes ("default seed") and Iceberg's own
//! writer leaves in place
constexpr uint8_t THETA_LG_K = 12;
constexpr uint64_t THETA_SEED = 9001;

datasketches::update_theta_sketch NewUpdateSketch() {
	return datasketches::update_theta_sketch::builder().set_lg_k(THETA_LG_K).set_seed(THETA_SEED).build();
}

datasketches::theta_union NewUnion() {
	return datasketches::theta_union::builder().set_lg_k(THETA_LG_K).set_seed(THETA_SEED).build();
}

//! Values whose in-memory form is their single-value serialization: little-endian integers and IEEE floats
template <class T>
void UpdateFixedWidth(datasketches::update_theta_sketch &sketch, const Vector &input) {
	for (auto &entry : input.ValidValues<T>()) {
		sketch.update(&entry.GetValue(), sizeof(T));
	}
}

void UpdateBoolean(datasketches::update_theta_sketch &sketch, const Vector &input) {
	for (auto &entry : input.ValidValues<bool>()) {
		const data_t byte = entry.GetValue() ? 0x01 : 0x00;
		sketch.update(&byte, sizeof(byte));
	}
}

void UpdateBytes(datasketches::update_theta_sketch &sketch, const Vector &input) {
	for (auto &entry : input.ValidValues<string_t>()) {
		auto &value = entry.GetValue();
		//! Like a NULL, a zero-length value is not counted: the Java sketch rejects an empty buffer
		if (value.GetSize() == 0) {
			continue;
		}
		sketch.update(value.GetData(), value.GetSize());
	}
}

void UpdateUUID(datasketches::update_theta_sketch &sketch, const Vector &input) {
	data_t bytes[16];
	for (auto &entry : input.ValidValues<hugeint_t>()) {
		BaseUUID::ToBlob(entry.GetValue(), bytes);
		sketch.update(bytes, sizeof(bytes));
	}
}

//! The unscaled value as two's-complement big-endian bytes, in the minimum number of bytes
template <class T>
void UpdateDecimal(datasketches::update_theta_sketch &sketch, const Vector &input) {
	constexpr idx_t WIDTH = sizeof(hugeint_t);
	data_t bytes[WIDTH];
	for (auto &entry : input.ValidValues<T>()) {
		hugeint_t value(entry.GetValue());
		auto upper = static_cast<uint64_t>(value.upper);
		for (idx_t byte = 0; byte < 8; byte++) {
			bytes[byte] = static_cast<data_t>(upper >> (56 - 8 * byte));
			bytes[8 + byte] = static_cast<data_t>(value.lower >> (56 - 8 * byte));
		}
		//! A leading byte is redundant when it only repeats the sign bit of the byte after it
		idx_t start = 0;
		while (start + 1 < WIDTH) {
			const bool next_is_negative = bytes[start + 1] >= 0x80;
			if ((bytes[start] == 0x00 && !next_is_negative) || (bytes[start] == 0xFF && next_is_negative)) {
				start++;
			} else {
				break;
			}
		}
		sketch.update(bytes + start, WIDTH - start);
	}
}

} // namespace

struct IcebergThetaSketch::State {
	State() : sketch(NewUpdateSketch()) {
	}

	//! The sketch with every value fed or merged so far, sorted
	datasketches::compact_theta_sketch Compact() const {
		if (!merged) {
			return sketch.compact();
		}
		if (sketch.is_empty()) {
			return merged->get_result();
		}
		auto all = *merged;
		all.update(sketch);
		return all.get_result();
	}

	//! Values fed with Update
	datasketches::update_theta_sketch sketch;
	//! Values of the sketches given to Merge
	unique_ptr<datasketches::theta_union> merged;
};

IcebergThetaSketch::IcebergThetaSketch() : state(make_uniq<State>()) {
}

IcebergThetaSketch::~IcebergThetaSketch() {
}

IcebergThetaSketch::IcebergThetaSketch(IcebergThetaSketch &&other) noexcept : state(std::move(other.state)) {
}

idx_t IcebergThetaSketch::MaxMemoryUsage() {
	//! The table of hashes grows to twice the nominal number of entries before it is cut back
	return sizeof(uint64_t) << (THETA_LG_K + 1U);
}

bool IcebergThetaSketch::SupportsType(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::DECIMAL:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::UUID:
	case LogicalTypeId::BLOB:
		return true;
	default:
		return false;
	}
}

void IcebergThetaSketch::Update(const Vector &input) {
	auto &type = input.GetType();
	auto &sketch = state->sketch;
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
		UpdateBoolean(sketch, input);
		return;
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::DATE:
		UpdateFixedWidth<int32_t>(sketch, input);
		return;
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
		UpdateFixedWidth<int64_t>(sketch, input);
		return;
	case LogicalTypeId::FLOAT:
		UpdateFixedWidth<float>(sketch, input);
		return;
	case LogicalTypeId::DOUBLE:
		UpdateFixedWidth<double>(sketch, input);
		return;
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::BLOB:
		UpdateBytes(sketch, input);
		return;
	case LogicalTypeId::UUID:
		UpdateUUID(sketch, input);
		return;
	case LogicalTypeId::DECIMAL:
		switch (type.InternalType()) {
		case PhysicalType::INT16:
			UpdateDecimal<int16_t>(sketch, input);
			return;
		case PhysicalType::INT32:
			UpdateDecimal<int32_t>(sketch, input);
			return;
		case PhysicalType::INT64:
			UpdateDecimal<int64_t>(sketch, input);
			return;
		case PhysicalType::INT128:
			UpdateDecimal<hugeint_t>(sketch, input);
			return;
		default:
			break;
		}
		break;
	default:
		break;
	}
	throw InternalException("IcebergThetaSketch: values of type %s cannot be fed to a sketch", type.ToString());
}

void IcebergThetaSketch::Merge(const IcebergThetaSketch &other) {
	if (!state->merged) {
		state->merged = make_uniq<datasketches::theta_union>(NewUnion());
	}
	state->merged->update(other.state->Compact());
}

vector<data_t> IcebergThetaSketch::Serialize() const {
	auto bytes = state->Compact().serialize();
	return vector<data_t>(bytes.begin(), bytes.end());
}

int64_t IcebergThetaSketch::GetDistinctCount() const {
	return static_cast<int64_t>(state->Compact().get_estimate());
}

} // namespace duckdb
