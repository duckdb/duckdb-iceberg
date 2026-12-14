-- A second data file: a polygon, and a row for 4_delete.sql to delete
INSERT INTO default.spark_geography
SELECT /*+ COALESCE(1) */ * FROM (
	SELECT 4, polygon, named_struct('label', 'polygon', 'g', polygon), array(polygon) FROM spark_geography_shapes
	UNION ALL
	SELECT 5, point, named_struct('label', 'deleted', 'g', CAST(NULL AS GEOGRAPHY(4326))), NULL FROM spark_geography_shapes
);
