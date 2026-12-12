CREATE OR REPLACE TABLE default.spark_rewrite_dangling_deletes_removed (
    id INT,
    category STRING,
    payload STRING
)
USING ICEBERG
PARTITIONED BY (category)
TBLPROPERTIES (
    'format-version' = '2',
    'write.delete.mode' = 'merge-on-read',
    'write.update.mode' = 'merge-on-read',
    'write.delete.granularity' = 'partition'
);

INSERT INTO default.spark_rewrite_dangling_deletes_removed VALUES
    (1, 'a', 'a1'),
    (2, 'a', 'a2'),
    (3, 'a', 'a3'),
    (9, 'c', 'c9');

INSERT INTO default.spark_rewrite_dangling_deletes_removed VALUES
    (4, 'a', 'a4');

DELETE FROM default.spark_rewrite_dangling_deletes_removed
WHERE id IN (2, 4);

INSERT INTO default.spark_rewrite_dangling_deletes_removed VALUES
    (7, 'a', 'a7');

CALL system.rewrite_data_files(
    table => 'default.spark_rewrite_dangling_deletes_removed',
    options => map('min-input-files', '2', 'remove-dangling-deletes', 'true')
);
