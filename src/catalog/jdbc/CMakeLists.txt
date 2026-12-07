add_library(iceberg_catalog_jdbc OBJECT jdbc_catalog_backend.cpp
                                        jdbc_connection.cpp jdbc_schema.cpp
                                        jdbc_sql_dialect.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_catalog_jdbc>
    PARENT_SCOPE)
