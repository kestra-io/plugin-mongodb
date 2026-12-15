package io.kestra.plugin.mongodb;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import org.bson.Document;
import org.junit.jupiter.api.Test;

import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.storages.StorageInterface;
import io.kestra.core.tenant.TenantService;
import io.kestra.core.utils.IdUtils;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Source files that Load and Bulk used to reject with bare parser errors: a UTF-8 byte order mark, written by Excel,
 * PowerShell and Notepad, and records that aren't objects.
 */
class LoadInputFileTest extends MongoDbContainer {
    private static final byte[] UTF8_BOM = {(byte) 0xEF, (byte) 0xBB, (byte) 0xBF};

    @Inject
    private StorageInterface storageInterface;

    @Test
    void loadSkipsAUtf8ByteOrderMark() throws Exception {
        var database = database();

        var output = load(database, upload(withBom("{\"_id\": 1, \"a\": 1}\n{\"_id\": 2, \"a\": 2}\n"))).run(runContextFactory.of());

        assertThat(output.getSize(), is(2L));
        assertThat(findAll(database), contains(new Document("_id", 1).append("a", 1), new Document("_id", 2).append("a", 2)));
    }

    @Test
    void bulkSkipsAUtf8ByteOrderMark() throws Exception {
        var database = database();

        var output = bulk(database, upload(withBom("{\"insertOne\": {\"document\": {\"_id\": 1, \"a\": 1}}}\n"))).run(runContextFactory.of());

        assertThat(output.getInsertedCount(), is(1));
        assertThat(findAll(database), contains(new Document("_id", 1).append("a", 1)));
    }

    @Test
    void fileShorterThanAByteOrderMarkIsReadFromItsStart() throws Exception {
        var database = database();

        var output = load(database, upload("{}".getBytes(StandardCharsets.UTF_8))).run(runContextFactory.of());

        assertThat(output.getSize(), is(1L));
        assertThat(findAll(database).size(), is(1));
    }

    @Test
    void jsonArrayFileFailsWithItsRecordNumber() throws Exception {
        var database = database();
        var load = load(database, upload("[{\"_id\": 1, \"a\": 1}, {\"_id\": 2, \"a\": 2}]".getBytes(StandardCharsets.UTF_8)));

        var e = assertThrows(RunnableTaskException.class, () -> load.run(runContextFactory.of()));

        assertThat(e.getMessage(), is(
            "Record 1 is an array, not an object: Load expects one JSON object per line, so put each object of the array on its own line (0 records applied before it)"
        ));
        assertThat(findAll(database), empty());
    }

    @Test
    void recordThatIsNotAnObjectFailsWithItsRecordNumber() throws Exception {
        var database = database();
        var load = load(database, upload("{\"_id\": 1}\n5\n".getBytes(StandardCharsets.UTF_8)));

        var e = assertThrows(RunnableTaskException.class, () -> load.run(runContextFactory.of()));

        assertThat(e.getMessage(), is("Record 2 is a number, not an object: Load expects one JSON object per line (0 records applied before it)"));
        assertThat(findAll(database), empty());
    }

    @Test
    void stringRecordFailsWithItsRecordNumber() throws Exception {
        var load = load(database(), upload("\"text\"\n".getBytes(StandardCharsets.UTF_8)));

        var e = assertThrows(RunnableTaskException.class, () -> load.run(runContextFactory.of()));

        assertThat(e.getMessage(), is("Record 1 is a string, not an object: Load expects one JSON object per line (0 records applied before it)"));
    }

    private static String database() {
        return "ut_" + IdUtils.create().toLowerCase(Locale.ROOT);
    }

    private static byte[] withBom(String content) throws Exception {
        var bytes = new ByteArrayOutputStream();
        bytes.write(UTF8_BOM);
        bytes.write(content.getBytes(StandardCharsets.UTF_8));
        return bytes.toByteArray();
    }

    private URI upload(byte[] content) throws Exception {
        try (var input = new ByteArrayInputStream(content)) {
            return storageInterface.put(TenantService.MAIN_TENANT, null, URI.create("/%s.ion".formatted(IdUtils.create())), input);
        }
    }

    private static Load load(String database, URI from) {
        return Load.builder()
            .id(IdUtils.create())
            .type(Load.class.getName())
            .connection(MongoDbConnection.builder().uri(Property.ofValue(connectionUri)).build())
            .database(Property.ofValue(database))
            .collection(Property.ofValue("docs"))
            .from(Property.ofValue(from.toString()))
            .build();
    }

    private static Bulk bulk(String database, URI from) {
        return Bulk.builder()
            .id(IdUtils.create())
            .type(Bulk.class.getName())
            .connection(MongoDbConnection.builder().uri(Property.ofValue(connectionUri)).build())
            .database(Property.ofValue(database))
            .collection(Property.ofValue("docs"))
            .from(Property.ofValue(from.toString()))
            .build();
    }

    private static List<Document> findAll(String database) {
        try (var client = getMongoClient()) {
            return client.getDatabase(database).getCollection("docs").find().sort(new Document("_id", 1)).into(new ArrayList<>());
        }
    }
}
