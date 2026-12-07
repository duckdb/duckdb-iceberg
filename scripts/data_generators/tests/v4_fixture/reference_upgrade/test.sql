CREATE TABLE v4_fixture.reference_upgrade (id INT) USING iceberg TBLPROPERTIES ('format-version'='3');

INSERT INTO v4_fixture.reference_upgrade VALUES (11);

ALTER TABLE v4_fixture.reference_upgrade SET TBLPROPERTIES ('format-version'='4');

INSERT INTO v4_fixture.reference_upgrade VALUES (42);
