/*
 * Regenerate the metadata-only fixture for the native planner's gated filesystem.
 * From the repository root, with ICEBERG_JAR set to the fixture-latest Spark
 * runtime jar and SPARK_HOME pointing to PySpark 4.1:
 *
 * classes=$(mktemp -d)
 * javac -cp "$ICEBERG_JAR" -d "$classes" scripts/persistent/LeafPlanningManifests.java
 * java -cp "$classes:$ICEBERG_JAR:$SPARK_HOME/jars/*" org.apache.iceberg.LeafPlanningManifests
 */
package org.apache.iceberg;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.types.Types;

public class LeafPlanningManifests {
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
    private static final PartitionSpec SPEC = PartitionSpec.unpartitioned();

    private static TrackedFile entry(String name) {
        DataFile file = DataFiles.builder(SPEC).withPath(name + ".parquet").withRecordCount(1).withFileSizeInBytes(1).build();
        return TrackedFileAdapters.asTrackedFile(file, SCHEMA);
    }

    public static void main(String[] args) throws Exception {
        // Relative file locations let the test gate the two leaf opens on disk.
        // The planner enumerates descriptors and never opens the data files.
        try (InMemoryFileIO io = new InMemoryFileIO()) {
            var specs = Map.of(SPEC.specId(), SPEC);
            var stats = Types.StructType.of();
            var root = V4ManifestWriter.createRoot(EncryptedFiles.plainAsEncryptedOutput(io.newOutputFile("root.parquet")),
                    specs, stats, Map.of(), SCHEMA.schemaId(), 1, 1, 0);
            try (root) {
                for (String name : List.of("a", "b")) {
                    var leaf = V4ManifestWriter.createLeaf(EncryptedFiles.plainAsEncryptedOutput(io.newOutputFile(name + ".parquet")),
                            specs, stats, Map.of(), SCHEMA.schemaId(), 1L);
                    try (leaf) {
                        for (int i = 0; i < 2050; i++) {
                            leaf.append(entry(name + "-" + i));
                        }
                    }
                    root.append(leaf.toTrackedManifest());
                }
                root.append(entry("direct"));
            }
            Path directory = Path.of("data/persistent/leaf_planning_manifests");
            java.nio.file.Files.createDirectories(directory);
            for (String file : List.of("root.parquet", "a.parquet", "b.parquet")) {
                java.nio.file.Files.write(directory.resolve(file), io.contents(file));
            }
        }
    }
}
