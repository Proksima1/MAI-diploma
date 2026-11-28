package discovery.fixtures;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Types;

public final class EqualityDeleteWriterMain {
    private EqualityDeleteWriterMain() {}

    public static void main(String[] args) {
        try {
            System.out.println(new ObjectMapper().writeValueAsString(writeDelete(args)));
        } catch (FixtureException failure) {
            System.err.println("M11 equality writer: " + failure.getMessage());
            System.exit(1);
        } catch (Exception | LinkageError failure) {
            // Library exceptions can include HTTP headers or configuration values.
            System.err.println("M11 equality writer failed: " + exceptionTypes(failure));
            System.exit(1);
        }
    }

    private static Map<String, Object> writeDelete(String[] args) throws IOException {
        if (args.length != 4) {
            throw new FixtureException("expected <namespace> <table> <base_snapshot_id> <id>");
        }
        TableIdentifier identifier = TableIdentifier.of(args[0], args[1]);
        long baseSnapshotId = Long.parseLong(args[2]);
        long id = Long.parseLong(args[3]);
        String catalogUrl = requireEnv("LAKEKEEPER_URL").replaceAll("/+$", "");
        if (!catalogUrl.endsWith("/catalog")) {
            catalogUrl += "/catalog";
        }

        try (RESTCatalog catalog = new RESTCatalog()) {
            catalog.initialize("m11-writer", Map.of(
                    CatalogProperties.URI, catalogUrl,
                    CatalogProperties.WAREHOUSE_LOCATION, requireEnv("LAKEKEEPER_WAREHOUSE"),
                    CatalogProperties.FILE_IO_IMPL, HostS3FileIO.class.getName()));

            Table table = catalog.loadTable(identifier);
            String endpoint = requireEnv("S3_ENDPOINT");
            if (!(table.io() instanceof HostS3FileIO)
                    || !endpoint.equals(table.io().properties().get("s3.endpoint"))) {
                throw new FixtureException("the loaded table FileIO does not use S3_ENDPOINT");
            }
            if (!(table instanceof HasTableOperations operations)
                    || operations.operations().current().formatVersion() != 2
                    || !table.spec().isUnpartitioned()) {
                throw new FixtureException("expected an unpartitioned Iceberg v2 table");
            }
            requireCurrentSnapshot(table, baseSnapshotId);

            Schema keySchema = table.schema().select("id");
            Types.NestedField keyField = keySchema.findField("id");
            if (keyField == null || !keyField.type().equals(Types.LongType.get())) {
                throw new FixtureException("expected an Iceberg long id field");
            }
            int fieldId = keyField.fieldId();
            GenericRecord key = GenericRecord.create(keySchema);
            key.setField("id", id);

            String filename = "m11-equality-" + UUID.randomUUID() + ".parquet";
            String path = table.locationProvider().newDataLocation(filename);
            if (!"s3".equals(URI.create(path).getScheme())) {
                throw new FixtureException("expected an s3:// table location");
            }
            EncryptedOutputFile output = table.encryption().encrypt(table.io().newOutputFile(path));
            GenericAppenderFactory factory = new GenericAppenderFactory(
                    table.schema(), table.spec(), new int[] {fieldId}, keySchema, null);
            EqualityDeleteWriter<Record> writer =
                    factory.newEqDeleteWriter(output, FileFormat.PARQUET, null);
            try (writer) {
                writer.write(key);
            }
            DeleteFile deleteFile = writer.toDeleteFile();

            table.refresh();
            requireCurrentSnapshot(table, baseSnapshotId);
            table.newRowDelta().validateFromSnapshot(baseSnapshotId).addDeletes(deleteFile).commit();

            Snapshot committed = catalog.loadTable(identifier).currentSnapshot();
            if (committed == null || !Long.valueOf(baseSnapshotId).equals(committed.parentId())) {
                throw new FixtureException("the new snapshot is not a child of the base snapshot");
            }
            return Map.of(
                    "snapshot_id", committed.snapshotId(),
                    "delete_path", path,
                    "equality_field_id", fieldId);
        }
    }

    private static void requireCurrentSnapshot(Table table, long expected) {
        Snapshot current = table.currentSnapshot();
        if (current == null || current.snapshotId() != expected) {
            throw new FixtureException("the base snapshot is no longer current");
        }
    }

    private static String requireEnv(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new FixtureException("missing environment variable " + name);
        }
        return value;
    }

    private static String exceptionTypes(Throwable failure) {
        StringBuilder types = new StringBuilder(failure.getClass().getSimpleName());
        for (Throwable cause = failure.getCause(); cause != null; cause = cause.getCause()) {
            types.append(" <- ").append(cause.getClass().getSimpleName());
        }
        return types.toString();
    }

    public static final class HostS3FileIO extends S3FileIO {
        @Override
        public void initialize(Map<String, String> properties) {
            // REST load may send an endpoint reachable only within the Compose network.
            Map<String, String> hostProperties = new HashMap<>(properties);
            hostProperties.put("s3.endpoint", requireEnv("S3_ENDPOINT"));
            hostProperties.put("client.region", requireEnv("S3_REGION"));
            hostProperties.put("s3.path-style-access", "true");
            hostProperties.put("s3.remote-signing-enabled", "false");
            hostProperties.put("s3.access-key-id", requireEnv("S3_ACCESS_KEY"));
            hostProperties.put("s3.secret-access-key", requireEnv("S3_SECRET_KEY"));
            hostProperties.remove("s3.session-token");
            super.initialize(hostProperties);
        }
    }

    private static final class FixtureException extends RuntimeException {
        FixtureException(String message) {
            super(message);
        }
    }
}
