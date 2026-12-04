#include "catch.hpp"
#include "core/metadata/manifest/mumbling_bitmap.hpp"
#include "duckdb/common/exception.hpp"

using namespace duckdb;

namespace {

string Bytes(std::initializer_list<uint8_t> bytes) {
	return string(bytes.begin(), bytes.end());
}

} // namespace

TEST_CASE("Mumbling bitmaps decode sparse and dense manifest positions", "[iceberg_mumbling]") {
	// A Java fixture from apache/iceberg-cpp's bitmap-java-fixtures.tsv. Two 5-bit descriptors span two bytes.
	auto bytes = Bytes({1, 34, 0, 0, 2, 0, 5, 0, 2, 0xf0, 0});
	bytes += string(4, '\xff') + string(28, '\0') + Bytes({100, 200});
	roaring::Roaring expected {356, 456};
	expected.addRange(0, 32);
	CHECK(DecodeMumblingBitmap(bytes) == expected);
	for (idx_t end = 0; end < bytes.size(); end++) {
		CHECK_THROWS_AS(DecodeMumblingBitmap(bytes.substr(0, end)), InvalidInputException);
	}
	CHECK_THROWS_WITH(DecodeMumblingBitmap(bytes + '\0'), Catch::Contains("Trailing bytes"));
	CHECK(DecodeMumblingBitmap(Bytes({1, 0, 0, 0, 0, 0})).isEmpty());
}

TEST_CASE("Mumbling descriptor exceptions restore high bits before adding the base", "[iceberg_mumbling]") {
	// The last PFOR example in Appendix A yields descriptors [6, 34, 8, 7].
	auto bytes = Bytes({1, 85, 0, 0, 4, 0, 0x32, 1, 6, 0x09, 1, 0xe0});
	bytes += Bytes({0, 1, 2, 3, 4, 5}) + string(32, '\xa0') + Bytes({0, 1, 2, 3, 4, 5, 6, 7, 0, 1, 2, 3, 4, 5, 6});
	roaring::Roaring expected;
	expected.addRange(0, 6);
	for (uint32_t pos = 256; pos < 512; pos += 8) {
		expected.add(pos);
		expected.add(pos + 2);
	}
	expected.addRange(512, 520);
	expected.addRange(768, 775);
	CHECK(DecodeMumblingBitmap(bytes) == expected);
}

TEST_CASE("Mumbling bitmaps address the entire v1 position range", "[iceberg_mumbling]") {
	SECTION("Only the final bit is set") {
		auto bytes = Bytes({1, 1, 0, 0, 0, 32});
		bytes += string(31 * 3, '\0'); // 31 chunks of empty containers
		bytes += Bytes({0x10, 1, 0, 255, 0x80, 255});
		CHECK(DecodeMumblingBitmap(bytes) == roaring::Roaring {2097151});
		CHECK(EncodeMumblingBitmap(roaring::Roaring {2097151}) == bytes);
	}
	SECTION("All bits are set") {
		auto bytes = Bytes({1, 0, 0, 32, 0, 32});
		for (idx_t chunk = 0; chunk < 32; chunk++) {
			bytes += Bytes({0, 0, 32});
		}
		bytes += string(8192 * 32, '\xff');
		roaring::Roaring expected;
		expected.addRange(0, 2097152);
		CHECK(DecodeMumblingBitmap(bytes) == expected);
	}
	SECTION("A position beyond the v1 range cannot be serialized") {
		CHECK_THROWS_AS(EncodeMumblingBitmap(roaring::Roaring {2097152}), InvalidInputException);
	}
}

TEST_CASE("Mumbling bitmaps reject inconsistent headers, descriptors and containers", "[iceberg_mumbling]") {
	CHECK_THROWS_WITH(DecodeMumblingBitmap(Bytes({2, 0, 0, 0, 0, 0})), Catch::Contains("version 2"));
	CHECK_THROWS_WITH(DecodeMumblingBitmap(Bytes({1, 0, 0, 0, 1, 32})), Catch::Contains("8193 containers"));
	CHECK_THROWS_WITH(DecodeMumblingBitmap(Bytes({1, 1, 0, 0, 0, 0})), Catch::Contains("cardinality"));
	auto header = Bytes({1, 1, 0, 0, 1, 0});
	CHECK_THROWS_WITH(DecodeMumblingBitmap(header + Bytes({0x45, 0, 0})), Catch::Contains("PFOR chunk header"));
	CHECK_THROWS_WITH(DecodeMumblingBitmap(header + Bytes({0x08, 1, 0})), Catch::Contains("PFOR chunk header"));
	CHECK_THROWS_WITH(DecodeMumblingBitmap(header + Bytes({0x10, 2, 0})), Catch::Contains("PFOR chunk header"));
	CHECK_THROWS_WITH(DecodeMumblingBitmap(header + Bytes({0x10, 1, 0, 1, 0x80})), Catch::Contains("PFOR exception"));
	CHECK_THROWS_WITH(DecodeMumblingBitmap(header + Bytes({0, 0, 64})), Catch::Contains("container descriptor"));
	CHECK_THROWS_WITH(DecodeMumblingBitmap(header + Bytes({8, 0, 255, 1})), Catch::Contains("container descriptor"));
	CHECK_THROWS_WITH(DecodeMumblingBitmap(header + Bytes({0, 0, 2, 3, 3})), Catch::Contains("strictly increasing"));
	CHECK_THROWS_WITH(DecodeMumblingBitmap(header + Bytes({0, 0, 32}) + string(32, '\0')),
	                  Catch::Contains("fewer than 32"));
	CHECK_THROWS_WITH(DecodeMumblingBitmap(header + Bytes({0, 0, 0})), Catch::Contains("cardinality"));
}
