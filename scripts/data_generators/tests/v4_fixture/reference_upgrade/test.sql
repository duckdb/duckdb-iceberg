CREATE TABLE v4_fixture.reference_upgrade (id INT) USING iceberg TBLPROPERTIES ('format-version'='3');

INSERT INTO v4_fixture.reference_upgrade SELECT CAST(11 + id AS INT) FROM range(0, 2, 1, 2);

ALTER TABLE v4_fixture.reference_upgrade SET TBLPROPERTIES ('format-version'='4');

INSERT INTO v4_fixture.reference_upgrade VALUES (42);
