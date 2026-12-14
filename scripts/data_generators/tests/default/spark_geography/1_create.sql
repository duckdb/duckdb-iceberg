CREATE OR REPLACE TABLE default.spark_geography (
	id INT,
	g GEOGRAPHY(4326),
	s STRUCT<label: STRING, g: GEOGRAPHY(4326)>,
	l ARRAY<GEOGRAPHY(4326)>
)
USING iceberg
TBLPROPERTIES ('format-version' = '3');
