#include "catch.hpp"
#include "catalog/rest/storage/aws.hpp"

using namespace duckdb;

TEST_CASE("SigV4 signs the encoded Iceberg REST path", "[iceberg_sigv4]") {
	AWSInput input;
	CHECK(input.WirePath().empty());
	CHECK(input.CanonicalPath() == "/");

	input.path_segments = {"tables", "example_基本"};
	CHECK(input.WirePath() == "/tables/example_%E5%9F%BA%E6%9C%AC");
	CHECK(input.CanonicalPath() == "/tables/example_%25E5%259F%25BA%25E6%259C%25AC");

	// An embedded slash is data. A colon stays literal on the wire and is escaped only when signing.
	input.path_segments = {"catalogs", "123:parent/child", "tables", "sales + tax"};
	CHECK(input.WirePath() == "/catalogs/123:parent%2Fchild/tables/sales%20%2B%20tax");
	CHECK(input.CanonicalPath() == "/catalogs/123%3Aparent%252Fchild/tables/sales%2520%252B%2520tax");

	input.path_segments = {"tables", "example_123"};
	CHECK(input.CanonicalPath() == "/tables/example_123");
}
