CREATE TABLE v4_fixture.reference_delete_manifest (id INT, part INT) USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read', 'commit.manifest-merge.enabled'='false');

INSERT INTO v4_fixture.reference_delete_manifest
SELECT /*+ COALESCE(1) */ * FROM VALUES (0,0),(1,0),(2,0),(3,0),(10,1),(11,1),(12,1) t(id,part);

DELETE FROM v4_fixture.reference_delete_manifest WHERE id IN (1,11);
