package org.apache.iceberg;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.mumbling.MumblingBitmaps;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;

// Spark's append writer emits direct root entries. Use Iceberg's own Parquet
// writers for the two roots and their shared leaves.
public class ReferenceLeafWriter {
    private final TableOperations ops;
    private final Types.StructType stats;

    public ReferenceLeafWriter(Table table) {
        this.ops = ((HasTableOperations) table).operations();
        this.stats = StatsUtil.statsWriteSchema(table.schema(), MetricsConfig.forTable(table));
    }

    public void publish(Snapshot staged) throws Exception {
        List<TrackedFile> files = readRoot(staged);
        files.sort(Comparator.comparingLong(file -> file.partition().get(0, Long.class)));
        if (files.size() != 2052) {
            throw new IllegalStateException("Expected one Spark data file per partition, got " + files.size());
        }
        long snapshotId = ops.newSnapshotId();
        TrackedFile largeLeaf = writeLeaf(files.subList(1, 2051), snapshotId, staged.sequenceNumber());
        TrackedFile lastLeaf = writeLeaf(files.subList(2051, 2052), snapshotId, staged.sequenceNumber());
        V4ManifestWriter root = newRoot(snapshotId);
        try (root) {
            root.append(files.get(0));
            root.append(largeLeaf);
            root.append(lastLeaf);
        }
        commit(root, snapshotId, DataOperations.APPEND,
                Map.of("added-data-files", "2052", "added-records", "2053", "total-data-files", "2052", "total-records", "2053"));

        List<TrackedFile> entries = readRoot(ops.current().currentSnapshot());
        if (entries.size() != 3 || entries.get(0).contentType() != FileContent.DATA
                || !largeLeaf.location().equals(entries.get(1).location())
                || !lastLeaf.location().equals(entries.get(2).location())) {
            throw new IllegalStateException("Expected a direct data file followed by the two populated Parquet leaves");
        }
        snapshotId = ops.newSnapshotId();
        V4ManifestWriter nextRoot = newRoot(snapshotId);
        try (nextRoot) {
            nextRoot.existing(entries.get(0));
            // Position 0 has two rows. Position 2048 starts the second DuckDB vector.
            maskFiles(nextRoot, entries.get(1), snapshotId, 3, 0, 2048);
            nextRoot.existing(entries.get(2));
        }
        commit(nextRoot, snapshotId, DataOperations.DELETE,
                Map.of("deleted-data-files", "2", "deleted-records", "3", "total-data-files", "2050", "total-records", "2050"));
    }

    public void maskUpgradedManifest() throws Exception {
        TableMetadata base = ops.current();
        List<TrackedFile> entries = readRoot(base.currentSnapshot());
        TrackedFile avro = entries.stream().filter(f -> f.fileFormat() == FileFormat.AVRO).findFirst().orElseThrow();
        TrackedFile data = entries.stream().filter(f -> f.contentType() == FileContent.DATA).findFirst().orElseThrow();
        if (entries.size() != 2 || avro.recordCount() != 2 || avro.manifestInfo().addedRowsCount() != 2) {
            throw new IllegalStateException("Expected two single-row files in the carried-forward Avro manifest");
        }
        long snapshotId = ops.newSnapshotId();
        V4ManifestWriter leaf = V4ManifestWriter.createLeaf(output("leaf"), base.specsById(), stats, Map.of(),
                base.currentSchemaId(), snapshotId);
        try (leaf) {
            leaf.existing(data);
        }
        V4ManifestWriter root = newRoot(snapshotId);
        try (root) {
            maskFiles(root, avro, snapshotId, 1, 0);
            root.append(leaf.toTrackedManifest());
        }
        commit(root, snapshotId, DataOperations.DELETE,
                Map.of("deleted-data-files", "1", "deleted-records", "1", "total-data-files", "2", "total-records", "2"));
    }

    public ManifestFile addEqualityDeletes(Table table) throws IOException {
        Schema keys = table.schema().select("id");
        RowDelta delta = table.newRowDelta();
        for (int id : List.of(2, 12)) {
            GenericRecord row = GenericRecord.create(keys);
            row.setField("id", id);
            String path = table.locationProvider().newDataLocation(UUID.randomUUID() + "-" + id + ".parquet");
            EqualityDeleteWriter<Record> writer = Parquet.writeDeletes(ops.io().newOutputFile(path)).forTable(table)
                    .rowSchema(keys).equalityFieldIds(keys.findField("id").fieldId())
                    .createWriterFunc(GenericParquetWriter::create).buildEqualityWriter();
            try (writer) {
                writer.write(row);
            }
            delta.addDeletes(writer.toDeleteFile());
        }
        delta.commit();
        Snapshot snapshot = table.currentSnapshot();
        return snapshot.deleteManifests(ops.io()).stream().filter(m -> m.snapshotId() == snapshot.snapshotId())
                .findFirst().orElseThrow();
    }

    private int equalityDeletePosition(ManifestFile manifest, int id) throws IOException {
        try (ManifestReader<DeleteFile> reader = ManifestFiles.readDeleteManifest(manifest, ops.io(), ops.current().specsById())) {
            for (DeleteFile file : reader) {
                if (file.location().endsWith("-" + id + ".parquet")) {
                    return file.pos().intValue();
                }
            }
        }
        throw new IllegalStateException("Missing equality delete for id=" + id);
    }

    public void maskEqualityDelete(ManifestFile manifest) throws Exception {
        int position = equalityDeletePosition(manifest, 2);
        Snapshot parent = ops.current().currentSnapshot();
        List<TrackedFile> entries = readRoot(parent);
        long snapshotId = ops.newSnapshotId();
        V4ManifestWriter root = newRoot(snapshotId);
        boolean masked = false;
        try (root) {
            for (TrackedFile entry : entries) {
                if (entry.contentType() == FileContent.DELETE_MANIFEST && entry.location().equals(manifest.path())) {
                    if (entry.recordCount() != 2 || entry.manifestInfo().formatVersion() != 0) {
                        throw new IllegalStateException("Expected the original two-entry Avro delete manifest");
                    }
                    maskFiles(root, entry, snapshotId, 1, position);
                    masked = true;
                } else {
                    root.existing(entry);
                }
            }
        }
        if (!masked) {
            throw new IllegalStateException("The upgraded root did not carry forward " + manifest.path());
        }
        commit(root, snapshotId, DataOperations.OVERWRITE, Map.of("removed-equality-delete-files", "1"));
    }

    public List<TrackedFile> readRoot(Snapshot snapshot) throws IOException {
        TableMetadata base = ops.current();
        ManifestFile root = RootManifestFile.from(snapshot, base.location(), ops.io());
        List<TrackedFile> files = new ArrayList<>();
        try (V4ManifestReader reader = V4ManifestReader.builder(root, ops.io(), base.schema(), base.specsById())
                .tableLocation(base.location()).metricsConfig(MetricsConfig.forTable(base)).build()) {
            reader.forEach(files::add);
        }
        return files;
    }

    private EncryptedOutputFile output(String kind) {
        String location = ops.metadataFileLocation(kind + "-" + UUID.randomUUID() + ".parquet");
        return ops.encryption().encrypt(ops.io().newOutputFile(location));
    }

    private TrackedFile writeLeaf(List<TrackedFile> files, long snapshotId, long olderSequence) throws IOException {
        TableMetadata base = ops.current();
        V4ManifestWriter leaf = V4ManifestWriter.createLeaf(output("leaf"), base.specsById(), stats, Map.of(),
                base.currentSchemaId(), snapshotId);
        try (leaf) {
            for (TrackedFile file : files) {
                if (file.partition().get(0, Long.class) == 17) {
                    leaf.appendAtSeq(file, olderSequence);
                } else {
                    leaf.append(file);
                }
            }
        }
        return leaf.toTrackedManifest();
    }

    private V4ManifestWriter newRoot(long snapshotId) {
        TableMetadata base = ops.current();
        return V4ManifestWriter.createRoot(output("root"), base.specsById(), stats, Map.of(), base.currentSchemaId(),
                snapshotId, base.nextSequenceNumber(), base.nextRowId());
    }

    private static void maskFiles(V4ManifestWriter root, TrackedFile manifest, long snapshotId, long rows,
                                  int... positions) throws Exception {
        ManifestBitmap deleted = MumblingBitmaps.newMutableBitmap(positions);
        ManifestInfo old = manifest.manifestInfo();
        ManifestInfo info = ManifestInfoStruct.builder().formatVersion(old.formatVersion())
                .addedFilesCount(old.addedFilesCount() - positions.length).addedRowsCount(old.addedRowsCount() - rows)
                .existingFilesCount(0).existingRowsCount(0).deletedFilesCount(positions.length).deletedRowsCount(rows)
                .replacedFilesCount(0).replacedRowsCount(0).modifiedFilesCount(0).modifiedRowsCount(0)
                .minSequenceNumber(old.minSequenceNumber()).dv(deleted).build();
        TrackedFile masked = new Delegates.DelegatingTrackedFile(manifest) {
            @Override
            public ManifestInfo manifestInfo() {
                return info;
            }
        };
        TrackingBuilder tracking = TrackingBuilder.from(manifest.tracking(), snapshotId);
        // The nightly changed both the getter and setter from ByteBuffer to ManifestBitmap.
        Class<?> bitmapType = Tracking.class.getMethod("deletedPositions").getReturnType();
        TrackingBuilder.class.getDeclaredMethod("deletedPositions", bitmapType)
                .invoke(tracking, bitmapType == ByteBuffer.class ? deleted.buffer() : deleted);
        // modify() only accepts data-file DVs. Feed the manifest-DV tracking to
        // the same write method used by all of Iceberg's status-specific methods.
        var write = V4ManifestWriter.class.getDeclaredMethod("write", TrackedFile.class, Tracking.class);
        write.setAccessible(true);
        write.invoke(root, masked, tracking.build());
    }

    private void commit(V4ManifestWriter root, long snapshotId, String operation, Map<String, String> summary) {
        TableMetadata base = ops.current();
        Snapshot parent = base.currentSnapshot();
        Snapshot snapshot = new BaseSnapshot(base.nextSequenceNumber(), snapshotId, parent == null ? null : parent.snapshotId(),
                System.currentTimeMillis(), operation, summary, base.currentSchemaId(), null, root.toTrackedManifest().location(),
                base.nextRowId(), root.assignedRowIds(), null);
        ops.commit(base, TableMetadata.buildFrom(base).setBranchSnapshot(snapshot, SnapshotRef.MAIN_BRANCH).build());
    }
}
