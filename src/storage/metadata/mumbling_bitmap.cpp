#include "storage/metadata/mumbling_bitmap.hpp"
#include "common/iceberg_metadata_reservation.hpp"

#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/bitpacking.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/storage/compression/chimp/algorithm/bit_reader.hpp"

namespace duckdb {
namespace {

constexpr uint32_t CONTAINER_BITS = 256;
constexpr uint8_t DENSE_BYTES = CONTAINER_BITS / 8;
constexpr idx_t MAX_CONTAINERS = MUMBLING_MAX_POSITIONS / CONTAINER_BITS;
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

idx_t PackedSize(idx_t count, uint8_t width) {
	return (count * width + 7) / 8;
}

BitReader ReadPacked(BitmapBytes &input, idx_t count, uint8_t width) {
	return BitReader(ReadBytes(input, PackedSize(count, width)));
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

//! Append the low 'width' bits of each value, MSB first, padding the last byte with zeros.
void WritePacked(string &output, const uint8_t *values, idx_t count, uint8_t width) {
	if (!width) {
		return;
	}
	const unsigned mask = (1U << width) - 1;
	unsigned pending = 0;
	unsigned bits = 0;
	for (idx_t i = 0; i < count; i++) {
		pending = (pending << width) | (values[i] & mask);
		bits += width;
		if (bits >= 8) {
			bits -= 8;
			output.push_back(static_cast<char>(pending >> bits));
		}
	}
	if (bits) {
		output.push_back(static_cast<char>(pending << (8 - bits)));
	}
}

void WriteDescriptorChunk(string &output, const uint8_t *lengths, idx_t count) {
	auto bounds = std::minmax_element(lengths, lengths + count);
	const auto base = *bounds.first;
	const auto max_width = BitpackingPrimitives::MinimumBitWidth<uint8_t>(*bounds.second - base);
	uint8_t values[PFOR_CHUNK_SIZE];
	for (idx_t i = 0; i < count; i++) {
		values[i] = lengths[i] - base;
	}

	// Minimize the combined primary, exception offset and exception value arrays.
	// Like Iceberg Java, prefer the wider primary on a tie.
	uint8_t low_width = 0;
	idx_t best_size = NumericLimits<idx_t>::Maximum();
	for (uint8_t width = 0; width <= max_width; width++) {
		const idx_t exceptions =
		    std::count_if(values, values + count, [width](uint8_t v) { return v >= (1U << width); });
		const auto size = PackedSize(count, width) + exceptions + PackedSize(exceptions, max_width - width);
		if (size <= best_size) {
			best_size = size;
			low_width = width;
		}
	}
	const uint8_t high_width = max_width - low_width;
	uint8_t offsets[PFOR_CHUNK_SIZE], high_bits[PFOR_CHUNK_SIZE];
	idx_t exceptions = 0;
	for (idx_t i = 0; i < count; i++) {
		if (values[i] >> low_width) {
			offsets[exceptions] = static_cast<uint8_t>(i);
			high_bits[exceptions++] = values[i] >> low_width;
		}
	}
	output.push_back(static_cast<char>((high_width << 4) | low_width));
	output.push_back(static_cast<char>(exceptions));
	output.push_back(static_cast<char>(base));
	WritePacked(output, values, count, low_width);
	output.append(const_char_ptr_cast(offsets), exceptions);
	WritePacked(output, high_bits, exceptions, high_width);
}

} // namespace

roaring::Roaring DecodeMumblingBitmap(const string &bytes, IcebergMetadataReservation *memory) {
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
	if (memory) {
		// One descriptor per Mumbling container. Each payload byte holds at most eight positions;
		// the Roaring result stores at most four bytes per position plus a directory per 64K range.
		auto positions = MinValue<idx_t>(container_count * CONTAINER_BITS, 8 * bytes.size());
		memory->Grow(container_count + 4 * positions + 64 * (1 + container_count / 256));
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

string EncodeMumblingBitmap(const roaring::Roaring &positions) {
	if (!positions.isEmpty() && positions.maximum() >= MUMBLING_MAX_POSITIONS) {
		throw InvalidInputException("Mumbling bitmap positions must be between 0 and %u", MUMBLING_MAX_POSITIONS - 1);
	}
	const auto container_count = positions.isEmpty() ? 0 : positions.maximum() / CONTAINER_BITS + 1;
	const auto cardinality = positions.cardinality();
	string output {1,
	               static_cast<char>(cardinality),
	               static_cast<char>(cardinality >> 8),
	               static_cast<char>(cardinality >> 16),
	               static_cast<char>(container_count),
	               static_cast<char>(container_count >> 8)};
	vector<uint8_t> lengths(container_count);
	string payload;
	auto it = positions.begin();
	const auto &end = positions.end();
	for (uint32_t i = 0; i < container_count; i++) {
		uint8_t offsets[CONTAINER_BITS];
		idx_t count = 0;
		while (it != end && *it / CONTAINER_BITS == i) {
			offsets[count++] = static_cast<uint8_t>(*it);
			++it;
		}
		if (count < DENSE_BYTES) {
			lengths[i] = static_cast<uint8_t>(count);
			payload.append(const_char_ptr_cast(offsets), count);
		} else {
			lengths[i] = DENSE_BYTES;
			uint8_t dense[DENSE_BYTES] {};
			for (idx_t j = 0; j < count; j++) {
				const auto bit = offsets[j];
				dense[bit / 8] |= 0x80 >> (bit % 8);
			}
			payload.append(const_char_ptr_cast(dense), DENSE_BYTES);
		}
	}
	for (idx_t i = 0; i < lengths.size(); i += PFOR_CHUNK_SIZE) {
		WriteDescriptorChunk(output, lengths.data() + i, MinValue<idx_t>(PFOR_CHUNK_SIZE, lengths.size() - i));
	}
	output += payload;
	return output;
}

} // namespace duckdb
