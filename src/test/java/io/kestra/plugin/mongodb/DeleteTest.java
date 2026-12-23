package io.kestra.plugin.mongodb;

import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.bson.Document;
import org.junit.jupiter.api.Test;

import com.mongodb.MongoException;
import com.mongodb.MongoSocketOpenException;
import com.mongodb.MongoSocketReadException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.ServerAddress;
import com.mongodb.client.MongoClient;
import com.mongodb.client.model.Indexes;

import io.kestra.core.models.property.Property;
import io.kestra.core.utils.IdUtils;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.sameInstance;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.jupiter.api.Assertions.assertThrows;

class DeleteTest extends MongoDbContainer {

    @Test
    void deleteManyWithoutFilterFails() throws Exception {
        var database = seed();

        var delete = delete(database).operation(Property.ofValue(Delete.Operation.DELETE_MANY)).build();

        var error = assertThrows(IllegalArgumentException.class, () -> delete.run(runContextFactory.of(Map.of())));
        assertThat(error.getMessage(), containsString("`filter` is required with DELETE_MANY"));
        assertThat(count(database), is(3L));
    }

    @Test
    void deleteManyWithoutFilterFailsWhenOperationIsAnExpression() throws Exception {
        var database = seed();

        var delete = delete(database).operation(Property.ofExpression("{{ operation }}")).build();

        assertThrows(IllegalArgumentException.class, () -> delete.run(runContextFactory.of(Map.of("operation", "DELETE_MANY"))));
        assertThat(count(database), is(3L));
    }

    @Test
    void deleteManyWithEmptyMapFilterFails() throws Exception {
        var database = seed();

        var delete = delete(database)
            .operation(Property.ofValue(Delete.Operation.DELETE_MANY))
            .filter(Map.of())
            .build();

        var error = assertThrows(IllegalArgumentException.class, () -> delete.run(runContextFactory.of(Map.of())));
        assertThat(error.getMessage(), containsString("`filter` must not be an empty map with DELETE_MANY"));
        assertThat(count(database), is(3L));
    }

    @Test
    void deleteManyWithEmptyStringFilterDeletesEverything() throws Exception {
        var database = seed();

        var delete = delete(database)
            .operation(Property.ofValue(Delete.Operation.DELETE_MANY))
            .filter("{}")
            .build();

        assertThat(delete.run(runContextFactory.of(Map.of())).getDeletedCount(), is(3L));
        assertThat(count(database), is(0L));
    }

    @Test
    void deleteManyWithFilterDeletesOnlyMatches() throws Exception {
        var database = seed();

        var delete = delete(database)
            .operation(Property.ofValue(Delete.Operation.DELETE_MANY))
            .filter(Map.of("status", "old"))
            .build();

        assertThat(delete.run(runContextFactory.of(Map.of())).getDeletedCount(), is(2L));
        assertThat(count(database), is(1L));
    }

    @Test
    void deleteOneWithoutFilterIsUnchanged() throws Exception {
        var database = seed();

        var delete = delete(database).build();

        assertThat(delete.run(runContextFactory.of(Map.of())).getDeletedCount(), is(1L));
        assertThat(count(database), is(2L));
    }

    @Test
    void deleteManyWithoutAnAnswerHasAnUnknownCount() {
        var runContext = runContextFactory.of(Map.of());
        var failure = new MongoSocketReadException("connection reset", new ServerAddress());

        var e = assertThrows(IllegalStateException.class, () -> failingDelete(failure, Delete.Operation.DELETE_MANY).run(runContext));

        assertThat(
            e.getMessage(),
            is("The DELETE_MANY failed before MongoDB confirmed it, so it's unknown how many documents were deleted. "
                + "A retry with the same filter deletes only the documents that are left: connection reset")
        );
        assertThat(e.getCause(), sameInstance(failure));
        assertThat(runContext.metrics(), empty());
    }

    @Test
    void deleteOneWithoutAnAnswerWarnsAboutRetrying() {
        var failure = new MongoSocketReadException("connection reset", new ServerAddress());

        var e = assertThrows(IllegalStateException.class, () -> failingDelete(failure, Delete.Operation.DELETE_ONE).run(runContextFactory.of(Map.of())));

        assertThat(e.getMessage(), containsString("so it's unknown whether the document was deleted. Retry only if the filter matches at most one document"));
    }

    @Test
    void deleteErrorsBeforeTheWriteIsSentAreRethrownUnchanged() {
        var labelled = new MongoSocketReadException("connection reset", new ServerAddress());
        labelled.addLabel("NoWritesPerformed");

        for (MongoException failure : List.of(
            new MongoTimeoutException("Timed out while waiting for a server"),
            new MongoSocketOpenException("connection refused", new ServerAddress()),
            labelled
        )) {
            var e = assertThrows(MongoException.class, () -> failingDelete(failure, Delete.Operation.DELETE_MANY).run(runContextFactory.of(Map.of())));

            assertThat(e, sameInstance(failure));
        }
    }

    @Test
    void collationDeletesRegardlessOfCase() throws Exception {
        var database = seedUsers();

        var output = delete(database)
            .collection(Property.ofValue("users"))
            .filter(Map.of("email", "alice@example.com"))
            .collation("{\"locale\": \"{{ locale }}\", \"strength\": 2}")
            .build()
            .run(runContextFactory.of(Map.of("locale", "en")));

        assertThat(output.getDeletedCount(), is(1L));
        assertThat(countUsers(database), is(0L));
    }

    @Test
    void collationFromAnExpressionInAMapIsRead() throws Exception {
        var database = seedUsers();

        var output = delete(database)
            .collection(Property.ofValue("users"))
            .filter(Map.of("email", "alice@example.com"))
            .collation(Map.of("locale", "en", "strength", "{{ strength }}", "caseLevel", "{{ caseLevel }}"))
            .build()
            .run(runContextFactory.of(Map.of("strength", 2, "caseLevel", false)));

        assertThat(output.getDeletedCount(), is(1L));
    }

    @Test
    void collationWithAnUnknownFieldFailsAndDeletesNothing() {
        var database = seedUsers();

        var delete = delete(database)
            .collection(Property.ofValue("users"))
            .filter(Map.of("email", "alice@example.com"))
            .collation(Map.of("locale", "en", "strenght", 2))
            .build();

        var e = assertThrows(IllegalArgumentException.class, () -> delete.run(runContextFactory.of(Map.of())));
        assertThat(
            e.getMessage(),
            is("`collation` has unknown field strenght: the supported fields are locale, caseLevel, caseFirst, strength, numericOrdering, alternate, maxVariable, normalization, backwards")
        );
        assertThat(countUsers(database), is(1L));
    }

    @Test
    void collationErrorsNameTheField() {
        var database = seedUsers();

        for (var test : List.of(
            Map.entry(Map.<String, Object>of("locale", "en", "strength", "high"), "`collation.strength` must be an integer, but is \"high\""),
            Map.entry(Map.<String, Object>of("locale", "en", "strength", 9), "`collation.strength` is invalid: "),
            Map.entry(Map.<String, Object>of("locale", 1), "`collation.locale` must be a string, but is 1"),
            Map.entry(Map.<String, Object>of("locale", "en", "backwards", "yes"), "`collation.backwards` must be true or false, but is \"yes\"")
        )) {
            var delete = delete(database)
                .collection(Property.ofValue("users"))
                .filter(Map.of("email", "alice@example.com"))
                .collation(test.getKey())
                .build();

            var e = assertThrows(IllegalArgumentException.class, () -> delete.run(runContextFactory.of(Map.of())));
            assertThat(e.getMessage(), startsWith(test.getValue()));
        }
        assertThat(countUsers(database), is(1L));
    }

    @Test
    void withoutCollationTheCaseMustMatch() throws Exception {
        var database = seedUsers();

        var output = delete(database)
            .collection(Property.ofValue("users"))
            .filter(Map.of("email", "alice@example.com"))
            .build()
            .run(runContextFactory.of(Map.of()));

        assertThat(output.getDeletedCount(), is(0L));
        assertThat(countUsers(database), is(1L));
    }

    @Test
    void hintUsesTheIndexOnDeleteMany() throws Exception {
        var database = seed();
        try (MongoClient client = getMongoClient()) {
            client.getDatabase(database).getCollection("delete").createIndex(Indexes.ascending("status"));
        }

        var output = delete(database)
            .operation(Property.ofValue(Delete.Operation.DELETE_MANY))
            .filter(Map.of("status", "old"))
            .hint(Map.of("status", 1))
            .build()
            .run(runContextFactory.of(Map.of()));

        assertThat(output.getDeletedCount(), is(2L));
    }

    @Test
    void hintNamingAMissingIndexFailsAndDeletesNothing() {
        var database = seed();

        var delete = delete(database)
            .filter(Map.of("status", "old"))
            .hint("missing_1")
            .build();

        var e = assertThrows(MongoException.class, () -> delete.run(runContextFactory.of(Map.of())));
        assertThat(e.getMessage(), containsString("hint provided does not correspond to an existing index"));
        assertThat(count(database), is(3L));
    }

    private String seedUsers() {
        var database = "ut_" + IdUtils.create().toLowerCase(Locale.ROOT);

        try (MongoClient client = getMongoClient()) {
            client.getDatabase(database).getCollection("users").insertOne(new Document("_id", 1).append("email", "Alice@Example.com"));
        }

        return database;
    }

    private long countUsers(String database) {
        try (MongoClient client = getMongoClient()) {
            return client.getDatabase(database).getCollection("users").countDocuments();
        }
    }

    private Delete failingDelete(MongoException failure, Delete.Operation operation) {
        return Delete.builder()
            .connection(FailingWriteConnection.builder().uri(Property.ofValue(connectionUri)).failure(failure).build())
            .database(Property.ofValue("ut_" + IdUtils.create().toLowerCase(Locale.ROOT)))
            .collection(Property.ofValue("delete"))
            .operation(Property.ofValue(operation))
            .filter("{}")
            .build();
    }

    private Delete.DeleteBuilder<?, ?> delete(String database) {
        return Delete.builder()
            .connection(MongoDbConnection.builder().uri(Property.ofValue(connectionUri)).build())
            .database(Property.ofValue(database))
            .collection(Property.ofValue("delete"));
    }

    private String seed() {
        var database = "ut_" + IdUtils.create().toLowerCase(Locale.ROOT);

        try (MongoClient client = getMongoClient()) {
            client.getDatabase(database).getCollection("delete").insertMany(List.of(
                new Document("status", "old"),
                new Document("status", "old"),
                new Document("status", "new")
            ));
        }

        return database;
    }

    private long count(String database) {
        try (MongoClient client = getMongoClient()) {
            return client.getDatabase(database).getCollection("delete").countDocuments();
        }
    }
}
