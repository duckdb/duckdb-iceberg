CREATE TABLE v4_fixture.reference_leaf (id BIGINT, part BIGINT) USING iceberg PARTITIONED BY (part)
TBLPROPERTIES ('format-version'='4', 'write.wap.enabled'='true');

ALTER TABLE v4_fixture.reference_leaf WRITE ORDERED BY id;
