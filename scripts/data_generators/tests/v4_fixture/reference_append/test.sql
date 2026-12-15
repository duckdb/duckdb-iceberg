CREATE TABLE v4_fixture.reference_append (old_id INT, part DATE) USING iceberg TBLPROPERTIES ('format-version'='4');

INSERT INTO v4_fixture.reference_append VALUES (11, NULL);

ALTER TABLE v4_fixture.reference_append RENAME COLUMN old_id TO id;

ALTER TABLE v4_fixture.reference_append ADD PARTITION FIELD part;

INSERT INTO v4_fixture.reference_append VALUES (42, DATE '2025-03-17');
