package io.kestra.plugin.mongodb;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.bson.Document;
import org.junit.jupiter.api.Test;

import com.mongodb.MongoException;
import com.mongodb.MongoSocketOpenException;
import com.mongodb.MongoSocketReadException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.MongoWriteException;
import com.mongodb.ServerAddress;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Indexes;

import io.kestra.core.models.property.Property;
import io.kestra.core.utils.IdUtils;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.jupiter.api.Assertions.assertThrows;

class UpdateTest extends MongoDbContainer {

    @Test
    void writeWithoutAnAnswerHasAnUnknownCount() {
        var runContext = runContextFactory.of();
        var failure = new MongoSocketReadException("connection reset", new ServerAddress());

        var e = assertThrows(IllegalStateException.class, () -> failingUpdate(failure, Update.Operation.UPDATE_MANY).run(runContext));

        assertThat(
            e.getMessage(),
            is("The UPDATE_MANY failed before MongoDB confirmed it, so it's unknown how many documents were updated; some may have been modified. "
                + "Check that the update is safe to apply twice before retrying (see the task's Failures section): connection reset")
        );
        assertThat(e.getCause(), sameInstance(failure));
        assertThat(runContext.metrics(), empty());
    }

    @Test
    void writeOfOneDocumentWithoutAnAnswerSaysTheDocumentIsUnknown() {
        var failure = new MongoSocketReadException("connection reset", new ServerAddress());

        var e = assertThrows(IllegalStateException.class, () -> failingUpdate(failure, Update.Operation.UPDATE_ONE).run(runContextFactory.of()));

        assertThat(e.getMessage().startsWith("The UPDATE_ONE failed before MongoDB confirmed it, so it's unknown whether the document was updated."), is(true));
    }

    @Test
    void errorsBeforeTheWriteIsSentAreRethrownUnchanged() {
        var labelled = new MongoSocketReadException("connection reset", new ServerAddress());
        labelled.addLabel("NoWritesPerformed");

        for (MongoException failure : List.of(
            new MongoTimeoutException("Timed out while waiting for a server"),
            new MongoSocketOpenException("connection refused", new ServerAddress()),
            labelled
        )) {
            var runContext = runContextFactory.of();

            var e = assertThrows(MongoException.class, () -> failingUpdate(failure, Update.Operation.UPDATE_MANY).run(runContext));

            assertThat(e, sameInstance(failure));
            assertThat(runContext.metrics(), empty());
        }
    }

    @Test
    void updateManyStoppingAtAFailingDocumentHasAnUnknownCount() {
        var database = newDatabase();
        try (var client = getMongoClient()) {
            MongoCollection<Document> collection = client.getDatabase(database).getCollection("unique");
            collection.createIndex(Indexes.ascending("code"), new IndexOptions().unique(true).sparse(true));
            collection.insertMany(List.of(new Document("_id", 1), new Document("_id", 2), new Document("_id", 3)));
        }

        var e = assertThrows(IllegalStateException.class, () -> update(database, Update.Operation.UPDATE_MANY).run(runContextFactory.of()));

        assertThat(
            e.getMessage().startsWith("The UPDATE_MANY failed when MongoDB stopped at a failing document, so it's unknown how many documents were updated"),
            is(true)
        );
        assertThat(e.getCause() instanceof MongoWriteException, is(true));
        // the first document was updated before the duplicate key stopped the write
        try (var client = getMongoClient()) {
            assertThat(client.getDatabase(database).getCollection("unique").countDocuments(new Document("code", "same")), is(1L));
        }
    }

    @Test
    void updateOneWriteErrorIsDefinite() {
        var database = newDatabase();
        try (var client = getMongoClient()) {
            MongoCollection<Document> collection = client.getDatabase(database).getCollection("unique");
            collection.createIndex(Indexes.ascending("code"), new IndexOptions().unique(true).sparse(true));
            collection.insertMany(List.of(new Document("_id", 1).append("code", "same"), new Document("_id", 2)));
        }

        var task = Update.builder()
            .connection(MongoDbConnection.builder().uri(Property.ofValue(connectionUri)).build())
            .database(Property.ofValue(database))
            .collection(Property.ofValue("unique"))
            .operation(Property.ofValue(Update.Operation.UPDATE_ONE))
            .filter(Map.of("_id", 2))
            .document(Map.of("$set", Map.of("code", "same")))
            .build();

        assertThrows(MongoWriteException.class, () -> task.run(runContextFactory.of()));
    }

    @Test
    void upsertInsertsTheDocumentWhenNoneMatches() throws Exception {
        var database = newDatabase();

        var output = options(database, "counters")
            .filter(Map.of("_id", "2026-12-22"))
            .document(Map.of("$inc", Map.of("runs", 1)))
            .upsert(Property.ofValue(true))
            .build()
            .run(runContextFactory.of());

        assertThat(output.getMatchedCount(), is(0L));
        assertThat(output.getUpsertedId(), is("2026-12-22"));
        assertThat(documents(database, "counters"), is(List.of(new Document("_id", "2026-12-22").append("runs", 1))));
    }

    @Test
    void withoutUpsertNoDocumentIsInserted() throws Exception {
        var database = newDatabase();

        var output = options(database, "counters")
            .filter(Map.of("_id", "2026-12-22"))
            .document(Map.of("$inc", Map.of("runs", 1)))
            .build()
            .run(runContextFactory.of());

        assertThat(output.getMatchedCount(), is(0L));
        assertThat(output.getUpsertedId(), nullValue());
        assertThat(documents(database, "counters"), empty());
    }

    @Test
    void replaceOneWithUpsertInsertsTheDocument() throws Exception {
        var database = newDatabase();

        var output = options(database, "users")
            .operation(Property.ofValue(Update.Operation.REPLACE_ONE))
            .filter(Map.of("_id", 7))
            .document(Map.of("name", "Bob"))
            .upsert(Property.ofExpression("{{ upsert }}"))
            .build()
            .run(runContextFactory.of(Map.of("upsert", true)));

        assertThat(output.getUpsertedId(), is("7"));
        assertThat(documents(database, "users"), is(List.of(new Document("_id", 7).append("name", "Bob"))));
    }

    @Test
    void arrayFiltersUpdateOnlyTheMatchingElements() throws Exception {
        var database = seedOrders();

        var output = options(database, "orders")
            .filter(Map.of("_id", 1))
            .document("{\"$set\": {\"items.$[i].qty\": 0}}")
            .arrayFilters(List.of(Map.of("i.sku", "a")))
            .build()
            .run(runContextFactory.of());

        assertThat(output.getModifiedCount(), is(1L));
        assertThat(quantities(database), is(List.of(0, 3)));
    }

    @Test
    void arrayFiltersAsAJsonStringAreRendered() throws Exception {
        var database = seedOrders();

        options(database, "orders")
            .operation(Property.ofValue(Update.Operation.UPDATE_MANY))
            .filter(Map.of("_id", 1))
            .document("{\"$set\": {\"items.$[i].qty\": 0}}")
            .arrayFilters("[{\"i.sku\": \"{{ sku }}\"}]")
            .build()
            .run(runContextFactory.of(Map.of("sku", "b")));

        assertThat(quantities(database), is(List.of(5, 0)));
    }

    @Test
    void arrayFiltersWithReplaceOneFail() {
        var database = seedOrders();

        var task = options(database, "orders")
            .operation(Property.ofValue(Update.Operation.REPLACE_ONE))
            .filter(Map.of("_id", 1))
            .document(Map.of("items", List.of()))
            .arrayFilters(List.of(Map.of("i.sku", "a")))
            .build();

        var e = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of()));
        assertThat(e.getMessage(), startsWith("`arrayFilters` can't be used with REPLACE_ONE"));
        assertThat(quantities(database), is(List.of(5, 3)));
    }

    @Test
    void arrayFiltersThatAreNotObjectsFail() {
        var task = options(newDatabase(), "orders")
            .filter(Map.of("_id", 1))
            .document("{\"$set\": {\"items.$[i].qty\": 0}}")
            .arrayFilters("[1]")
            .build();

        var e = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of()));
        assertThat(e.getMessage(), is("`arrayFilters` must only hold JSON objects, but holds a int32"));
    }

    @Test
    void collationMatchesRegardlessOfCase() throws Exception {
        var database = newDatabase();
        try (var client = getMongoClient()) {
            client.getDatabase(database).getCollection("users").insertOne(new Document("_id", 1).append("email", "Alice@Example.com"));
        }

        var output = options(database, "users")
            .filter(Map.of("email", "alice@example.com"))
            .document(Map.of("$set", Map.of("active", false)))
            .collation(Map.of("locale", "en", "strength", 2))
            .build()
            .run(runContextFactory.of());

        assertThat(output.getModifiedCount(), is(1L));
    }

    @Test
    void collationWithAnUnknownFieldFails() {
        var task = options(newDatabase(), "users")
            .filter(Map.of("email", "alice@example.com"))
            .document(Map.of("$set", Map.of("active", false)))
            .collation("{\"locale\": \"en\", \"strenght\": 2}")
            .build();

        var e = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of()));
        assertThat(e.getMessage(), startsWith("`collation` has unknown field strenght: the supported fields are locale, "));
    }

    @Test
    void hintUsesTheNamedIndexOrKeyPattern() throws Exception {
        var database = newDatabase();
        try (var client = getMongoClient()) {
            var collection = client.getDatabase(database).getCollection("users");
            collection.createIndex(Indexes.ascending("email"));
            collection.insertOne(new Document("_id", 1).append("email", "a@example.com"));
        }

        for (Object hint : List.of("email_1", "{\"email\": 1}", Map.of("email", 1))) {
            var output = options(database, "users")
                .filter(Map.of("email", "a@example.com"))
                .document(Map.of("$inc", Map.of("n", 1)))
                .hint(hint)
                .build()
                .run(runContextFactory.of());

            assertThat(output.getModifiedCount(), is(1L));
        }
    }

    @Test
    void hintNamingAMissingIndexFails() {
        var database = seedOrders();

        var task = options(database, "orders")
            .filter(Map.of("_id", 1))
            .document(Map.of("$set", Map.of("done", true)))
            .hint("missing_1")
            .build();

        var e = assertThrows(MongoException.class, () -> task.run(runContextFactory.of()));
        assertThat(e.getMessage(), containsString("hint provided does not correspond to an existing index"));
    }

    private Update.UpdateBuilder<?, ?> options(String database, String collection) {
        return Update.builder()
            .connection(MongoDbConnection.builder().uri(Property.ofValue(connectionUri)).build())
            .database(Property.ofValue(database))
            .collection(Property.ofValue(collection));
    }

    private String seedOrders() {
        var database = newDatabase();
        try (var client = getMongoClient()) {
            client.getDatabase(database).getCollection("orders").insertOne(new Document("_id", 1).append("items", List.of(
                new Document("sku", "a").append("qty", 5),
                new Document("sku", "b").append("qty", 3)
            )));
        }
        return database;
    }

    private List<Integer> quantities(String database) {
        try (var client = getMongoClient()) {
            var order = client.getDatabase(database).getCollection("orders").find(new Document("_id", 1)).first();
            return order.getList("items", Document.class).stream().map(item -> item.getInteger("qty")).toList();
        }
    }

    private List<Document> documents(String database, String collection) {
        try (var client = getMongoClient()) {
            return client.getDatabase(database).getCollection(collection).find().into(new ArrayList<>());
        }
    }

    private Update update(String database, Update.Operation operation) {
        return Update.builder()
            .connection(MongoDbConnection.builder().uri(Property.ofValue(connectionUri)).build())
            .database(Property.ofValue(database))
            .collection(Property.ofValue("unique"))
            .operation(Property.ofValue(operation))
            .filter(Map.of())
            .document(Map.of("$set", Map.of("code", "same")))
            .build();
    }

    private Update failingUpdate(MongoException failure, Update.Operation operation) {
        return Update.builder()
            .connection(FailingWriteConnection.builder().uri(Property.ofValue(connectionUri)).failure(failure).build())
            .database(Property.ofValue(newDatabase()))
            .collection(Property.ofValue("failing"))
            .operation(Property.ofValue(operation))
            .filter(Map.of())
            .document(Map.of("$set", Map.of("done", true)))
            .build();
    }

    private static String newDatabase() {
        return "ut_" + IdUtils.create().toLowerCase(Locale.ROOT);
    }
}
