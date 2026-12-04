#include "core/metadata/manifest/mumbling_bitmap.hpp"

#include "duckdb/common/vector.hpp"
#include "duckdb/storage/compression/chimp/algorithm/bit_reader.hpp"

namespace duckdb {
namespace {

constexpr uint32_t CONTAINER_BITS = 256;
constexpr uint8_t DENSE_BYTES = CONTAINER_BITS / 8;
constexpr idx_t MAX_CONTAINERS = 8192;
constexpr idx_t PFOR_CHUNK_SIZE = 256;

using BitmapBytes = unsafe_array_ptr<const uint8_t>;

BitmapBytes ReadBytes(BitmapBytes &input, idx_t count) {
	if (count > input.size()) {
		throw InvalidInputException("Truncated Mumbling bitmap");
	}
	auto bytes = input.SubArray(0, count);
	input = input.SubArray(count, input.size() - count);
	return bytes;
}

BitReader ReadPacked(BitmapBytes &input, idx_t count, uint8_t width) {
	return BitReader(ReadBytes(input, (count * width + 7) / 8));
}

//! Each PFOR chunk stores the low bits of all descriptors, then the offsets and high bits of exceptions.
void ReadDescriptorChunk(BitmapBytes &input, uint8_t *lengths, idx_t count) {
	auto header = ReadBytes(input, 3);
	const uint8_t low_width = header[0] & 0x0f;
	const uint8_t high_width = header[0] >> 4;
	const auto exceptions = header[1];
	const auto base = header[2];
	if (low_width + high_width > 8 || exceptions > count || (exceptions && !high_width)) {
		throw InvalidInputException("Invalid PFOR chunk header in Mumbling bitmap");
	}

	auto low_bits = ReadPacked(input, count, low_width);
	for (idx_t i = 0; i < count; i++) {
		lengths[i] = low_bits.ReadValue<uint8_t>(low_width);
	}
	auto offsets = ReadBytes(input, exceptions);
	auto high_bits = ReadPacked(input, exceptions, high_width);
	for (auto offset : offsets) {
		auto high = high_bits.ReadValue<uint8_t>(high_width);
		if (offset >= count || !high || (lengths[offset] >> low_width) != 0) {
			throw InvalidInputException("Invalid PFOR exception in Mumbling bitmap");
		}
		lengths[offset] |= high << low_width;
	}
	for (idx_t i = 0; i < count; i++) {
		const auto descriptor = base + lengths[i];
		if (descriptor >= 2 * DENSE_BYTES) {
			throw InvalidInputException("Unknown Mumbling bitmap container descriptor %d", descriptor);
		}
		// The low five bits of a dense descriptor are ignored.
		lengths[i] = MinValue<int>(descriptor, DENSE_BYTES);
	}
}

void ReadContainer(BitmapBytes &input, uint32_t first_position, uint8_t length, roaring::Roaring &result) {
	auto container = ReadBytes(input, length);
	uint32_t positions[CONTAINER_BITS];
	idx_t count = 0;
	if (length == DENSE_BYTES) {
		for (uint32_t bit = 0; bit < CONTAINER_BITS; bit++) {
			if (container[bit / 8] & (0x80 >> (bit % 8))) {
				positions[count++] = first_position + bit;
			}
		}
		if (count < DENSE_BYTES) {
			throw InvalidInputException("Dense Mumbling bitmap container has fewer than 32 set bits");
		}
	} else {
		for (idx_t i = 0; i < length; i++) {
			if (i && container[i] <= container[i - 1]) {
				throw InvalidInputException("Mumbling bitmap sparse positions must be strictly increasing");
			}
			positions[count++] = first_position + container[i];
		}
	}
	result.addMany(count, positions);
}

} // namespace

roaring::Roaring DecodeMumblingBitmap(const string &bytes) {
	BitmapBytes input(const_data_ptr_cast(bytes.data()), bytes.size());
	auto header = ReadBytes(input, 6);
	if (header[0] != 1) {
		throw InvalidInputException("Unsupported Mumbling bitmap version %d", header[0]);
	}
	const uint32_t cardinality = header[1] | (header[2] << 8) | (header[3] << 16);
	const uint32_t container_count = header[4] | (header[5] << 8);
	if (container_count > MAX_CONTAINERS || cardinality > container_count * CONTAINER_BITS) {
		throw InvalidInputException("Invalid Mumbling bitmap header (%u containers, cardinality %u)", container_count,
		                            cardinality);
	}
	vector<uint8_t> lengths(container_count);
	for (idx_t i = 0; i < lengths.size(); i += PFOR_CHUNK_SIZE) {
		ReadDescriptorChunk(input, lengths.data() + i, MinValue<idx_t>(PFOR_CHUNK_SIZE, lengths.size() - i));
	}
	roaring::Roaring result;
	for (uint32_t i = 0; i < container_count; i++) {
		if (lengths[i]) {
			ReadContainer(input, i * CONTAINER_BITS, lengths[i], result);
		}
	}
	if (!input.empty()) {
		throw InvalidInputException("Trailing bytes in Mumbling bitmap");
	}
	if (result.cardinality() != cardinality) {
		throw InvalidInputException("Mumbling bitmap cardinality does not match its containers");
	}
	return result;
}

} // namespace duckdb
