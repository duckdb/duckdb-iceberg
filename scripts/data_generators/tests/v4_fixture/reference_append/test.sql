CREATE TABLE v4_fixture.reference_append (id INT) USING iceberg TBLPROPERTIES ('format-version'='4');

INSERT INTO v4_fixture.reference_append VALUES (11), (42);
