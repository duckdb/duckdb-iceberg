-- The first data file: a point, a line and a row of NULLs
INSERT INTO default.spark_geography
SELECT /*+ COALESCE(1) */ * FROM (
	SELECT 1, point, named_struct('label', 'point', 'g', point), array(point, line) FROM spark_geography_shapes
	UNION ALL
	SELECT 2, line, named_struct('label', 'line', 'g', line), array() FROM spark_geography_shapes
	UNION ALL
	SELECT 3, NULL, NULL, NULL
);
