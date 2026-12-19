package io.kestra.plugin.mongodb;

import java.io.BufferedInputStream;
import java.util.*;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import org.bson.BsonDocument;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.google.common.collect.ImmutableMap;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.FileSerde;

import lombok.NoArgsConstructor;
import lombok.experimental.SuperBuilder;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;

@KestraTest
class AggregateTest extends MongoDbContainer {
    private static final String DATABASE_NAME = "test_db";
    private static final String COLLECTION_NAME = "test_collection";

    @BeforeEach
    void setUp() {
        // Set up test data before each test
        try (MongoClient client = MongoClients.create(connectionUri)) {
            MongoDatabase database = client.getDatabase(DATABASE_NAME);
            MongoCollection<Document> collection = database.getCollection(COLLECTION_NAME);

            // Clear existing data
            collection.drop();

            // Insert test documents
            collection.insertMany(
                Arrays.asList(
                    new Document("_id", 1)
                        .append("title", "Book One")
                        .append("author", "Author A")
                        .append("category", "Fiction")
                        .append("price", 25.99)
                        .append("quantity", 10)
                        .append("status", "available"),

                    new Document("_id", 2)
                        .append("title", "Book Two")
                        .append("author", "Author B")
                        .append("category", "Non-Fiction")
                        .append("price", 35.50)
                        .append("quantity", 5)
                        .append("status", "available"),

                    new Document("_id", 3)
                        .append("title", "Book Three")
                        .append("author", "Author C")
                        .append("category", "Science")
                        .append("price", 45.99)
                        .append("quantity", 3)
                        .append("status", "available"),

                    new Document("_id", 4)
                        .append("title", "Book Four")
                        .append("author", "Author A")
                        .append("category", "Fiction")
                        .append("price", 19.99)
                        .append("quantity", 8)
                        .append("status", "available"),

                    new Document("_id", 5)
                        .append("title", "Book Five")
                        .append("author", "Author B")
                        .append("category", "Technology")
                        .append("price", 55.00)
                        .append("quantity", 0)
                        .append("status", "out_of_stock")
                )
            );
        }
    }

    @Test
    void doesNotEvaluateExpressionsFoundInData() throws Exception {
        insertLiteralLabel();
        var runContext = runContextFactory.of(Map.of("payload", "{{ 6 * 7 }}"));

        var output = literalLabelAggregate(
            Property.ofValue(List.of(Map.of("$match", Map.of("label", "{{ payload }}"))))
        ).run(runContext);

        assertThat(output.getSize(), is(1L));
    }

    @Test
    void doesNotEvaluateExpressionsFoundInDataWithExpressionPipeline() throws Exception {
        insertLiteralLabel();
        var runContext = runContextFactory.of(Map.of("stages", "[{\"$match\": {\"label\": \"{{ 6 * 7 }}\"}}]"));

        var output = literalLabelAggregate(Property.ofExpression("{{ stages }}")).run(runContext);

        assertThat(output.getSize(), is(1L));
    }

    private void insertLiteralLabel() {
        try (MongoClient client = MongoClients.create(connectionUri)) {
            var collection = client.getDatabase(DATABASE_NAME).getCollection("literal_label");
            collection.drop();
            collection.insertOne(new Document("_id", 1).append("label", "{{ 6 * 7 }}"));
        }
    }

    private Aggregate literalLabelAggregate(Property<List<Map<String, Object>>> pipeline) {
        return Aggregate.builder()
            .connection(MongoDbConnection.builder().uri(Property.ofValue(connectionUri)).build())
            .database(Property.ofValue(DATABASE_NAME))
            .collection(Property.ofValue("literal_label"))
            .pipeline(pipeline)
            .build();
    }

    @SuppressWarnings("unchecked")
    @Test
    void testSimpleAggregation() throws Exception {
        RunContext runContext = runContextFactory.of(ImmutableMap.of());

        Aggregate aggregate = Aggregate.builder()
            .connection(
                MongoDbConnection.builder()
                    .uri(Property.ofValue(connectionUri))
                    .build()
            )
            .database(Property.ofValue(DATABASE_NAME))
            .collection(Property.ofValue(COLLECTION_NAME))
            .pipeline(
                Property.ofValue(
                    Arrays.asList(
                        ImmutableMap.of(
                            "$match", ImmutableMap.of(
                                "status", "available"
                            )
                        ),
                        ImmutableMap.of(
                            "$group", ImmutableMap.of(
                                "_id", "$category",
                                "totalBooks", ImmutableMap.of("$sum", 1),
                                "avgPrice", ImmutableMap.of("$avg", "$price"),
                                "totalQuantity", ImmutableMap.of("$sum", "$quantity")
                            )
                        ),
                        ImmutableMap.of("$sort", ImmutableMap.of("totalBooks", -1))
                    )
                )
            )
            .build();

        Aggregate.Output output = aggregate.run(runContext);

        assertThat(output.getSize(), is(3L));
        assertThat(output.getRows(), hasSize(3));

        Map<String, Object> result = (Map<String, Object>) output.getRows().get(0);
        assertThat(result.get("_id"), is("Fiction"));
        assertThat(result.get("totalBooks"), is(2));
    }

    @SuppressWarnings("unchecked")
    @Test
    void testGroupByAuthor() throws Exception {
        RunContext runContext = runContextFactory.of(ImmutableMap.of());

        Aggregate aggregate = Aggregate.builder()
            .connection(
                MongoDbConnection.builder()
                    .uri(Property.ofValue(connectionUri))
                    .build()
            )
            .database(Property.ofValue(DATABASE_NAME))
            .collection(Property.ofValue(COLLECTION_NAME))
            .pipeline(
                Property.ofValue(
                    Arrays.asList(
                        ImmutableMap.of(
                            "$group", ImmutableMap.of(
                                "_id", "$author",
                                "bookCount", ImmutableMap.of("$sum", 1),
                                "titles", ImmutableMap.of("$push", "$title")
                            )
                        ),
                        ImmutableMap.of("$sort", ImmutableMap.of("bookCount", -1))
                    )
                )
            )
            .build();

        Aggregate.Output output = aggregate.run(runContext);

        assertThat(output.getSize(), is(3L));
        assertThat(output.getRows(), hasSize(3));

        // Author A and Author B both have 2 books
        Map<String, Object> topAuthor = (Map<String, Object>) output.getRows().get(0);
        assertThat(topAuthor.get("bookCount"), is(2));
        assertThat(topAuthor.get("titles"), instanceOf(List.class));
        assertThat(((List<?>) topAuthor.get("titles")).size(), is(2));
    }

    @SuppressWarnings("unchecked")
    @Test
    void testProjection() throws Exception {
        RunContext runContext = runContextFactory.of(ImmutableMap.of());

        Aggregate aggregate = Aggregate.builder()
            .connection(
                MongoDbConnection.builder()
                    .uri(Property.ofValue(connectionUri))
                    .build()
            )
            .database(Property.ofValue(DATABASE_NAME))
            .collection(Property.ofValue(COLLECTION_NAME))
            .pipeline(
                Property.ofValue(
                    Arrays.asList(
                        ImmutableMap.of(
                            "$project", ImmutableMap.of(
                                "title", 1,
                                "discountedPrice", ImmutableMap.of("$multiply", Arrays.asList("$price", 0.9)),
                                "inStock", ImmutableMap.of("$gt", Arrays.asList("$quantity", 0))
                            )
                        ),
                        ImmutableMap.of("$sort", ImmutableMap.of("_id", 1))
                    )
                )
            )
            .build();

        Aggregate.Output output = aggregate.run(runContext);

        assertThat(output.getSize(), is(5L));
        assertThat(output.getRows(), hasSize(5));

        Map<String, Object> firstBook = (Map<String, Object>) output.getRows().get(0);
        assertThat(firstBook.get("_id"), is(1));
        assertThat(firstBook.get("title"), is("Book One"));
        assertThat(firstBook.get("inStock"), is(true));
        assertThat(
            ((Number) firstBook.get("discountedPrice")).doubleValue(),
            closeTo(23.391, 0.001)
        );
    }

    @SuppressWarnings("unchecked")
    @Test
    void testWithStore() throws Exception {
        RunContext runContext = runContextFactory.of(ImmutableMap.of());

        Aggregate aggregate = Aggregate.builder()
            .connection(
                MongoDbConnection.builder()
                    .uri(Property.ofValue(connectionUri))
                    .build()
            )
            .database(Property.ofValue(DATABASE_NAME))
            .collection(Property.ofValue(COLLECTION_NAME))
            .pipeline(
                Property.ofValue(
                    Arrays.asList(
                        ImmutableMap.of(
                            "$group", ImmutableMap.of(
                                "_id", "$status",
                                "count", ImmutableMap.of("$sum", 1),
                                "avgPrice", ImmutableMap.of("$avg", "$price")
                            )
                        )
                    )
                )
            )
            .store(Property.ofValue(FetchType.STORE))
            .build();

        Aggregate.Output output = aggregate.run(runContext);

        assertThat(output.getUri(), is(notNullValue()));
        assertThat(output.getRows(), is(nullValue()));
        assertThat(output.getSize(), is(2L));

        // Verify stored file content
        try (var inputStream = new BufferedInputStream(runContext.storage().getFile(output.getUri()))) {
            List<Object> storedRows = FileSerde.readAll(inputStream).collectList().block();
            assertThat(storedRows.size(), is(2));
        }
    }

    @Test
    void outWritesTargetWithoutReadingItBack() throws Exception {
        var target = "aggregate_out_target";
        try (var client = MongoClients.create(connectionUri)) {
            client.getDatabase(DATABASE_NAME).getCollection(target).drop();
        }

        for (var store : List.of(FetchType.FETCH, FetchType.FETCH_ONE, FetchType.STORE, FetchType.NONE)) {
            CapturingConnection.clear();

            var output = Aggregate.builder()
                .connection(CapturingConnection.builder().uri(Property.ofValue(connectionUri)).build())
                .database(Property.ofValue(DATABASE_NAME))
                .collection(Property.ofValue(COLLECTION_NAME))
                .pipeline(
                    Property.ofValue(
                        List.of(
                            Map.of("$match", Map.of("category", "Fiction")),
                            Map.of("$out", target)
                        )
                    )
                )
                .store(Property.ofValue(store))
                .build()
                .run(runContextFactory.of());

            assertThat(store.name(), output.getRows(), is(nullValue()));
            assertThat(store.name(), output.getRow(), is(nullValue()));
            assertThat(store.name(), output.getUri(), is(nullValue()));
            assertThat(store.name(), output.getSize(), is(0L));
            assertThat(store.name(), CapturingConnection.findCommands, is(empty()));
        }

        try (var client = MongoClients.create(connectionUri)) {
            assertThat(client.getDatabase(DATABASE_NAME).getCollection(target).countDocuments(), is(2L));
        }
    }

    @Test
    void outGivenAsJsonStringPipelineIsNotReadBack() throws Exception {
        var target = "aggregate_out_json_target";
        try (var client = MongoClients.create(connectionUri)) {
            client.getDatabase(DATABASE_NAME).getCollection(target).drop();
        }
        var runContext = runContextFactory.of(
            Map.of(
                "stages", "[{\"$match\": {\"category\": \"Fiction\"}}, {\"$out\": \"%s\"}]".formatted(target)
            )
        );
        CapturingConnection.clear();

        var output = Aggregate.builder()
            .connection(CapturingConnection.builder().uri(Property.ofValue(connectionUri)).build())
            .database(Property.ofValue(DATABASE_NAME))
            .collection(Property.ofValue(COLLECTION_NAME))
            .pipeline(Property.ofExpression("{{ stages }}"))
            .build()
            .run(runContext);

        assertThat(output.getRows(), is(nullValue()));
        assertThat(output.getSize(), is(0L));
        assertThat(CapturingConnection.findCommands, is(empty()));
        try (var client = MongoClients.create(connectionUri)) {
            assertThat(client.getDatabase(DATABASE_NAME).getCollection(target).countDocuments(), is(2L));
        }
    }

    @Test
    void mergeDoesNotReturnDocumentsAlreadyInTarget() throws Exception {
        var target = "aggregate_merge_target";
        try (var client = MongoClients.create(connectionUri)) {
            var collection = client.getDatabase(DATABASE_NAME).getCollection(target);
            collection.drop();
            collection.insertMany(
                List.of(
                    new Document("_id", 100).append("title", "Existing One"),
                    new Document("_id", 101).append("title", "Existing Two")
                )
            );
        }
        CapturingConnection.clear();

        var output = Aggregate.builder()
            .connection(CapturingConnection.builder().uri(Property.ofValue(connectionUri)).build())
            .database(Property.ofValue(DATABASE_NAME))
            .collection(Property.ofValue(COLLECTION_NAME))
            .pipeline(
                Property.ofValue(
                    List.of(
                        Map.of("$match", Map.of("author", "Author A")),
                        Map.of("$merge", Map.of("into", target))
                    )
                )
            )
            .build()
            .run(runContextFactory.of());

        assertThat(output.getRows(), is(nullValue()));
        assertThat(output.getSize(), is(0L));
        assertThat(CapturingConnection.findCommands, is(empty()));

        try (var client = MongoClients.create(connectionUri)) {
            assertThat(client.getDatabase(DATABASE_NAME).getCollection(target).countDocuments(), is(4L));
        }
    }

    @SuppressWarnings("unchecked")
    @Test
    void testComplexPipeline() throws Exception {
        RunContext runContext = runContextFactory.of(ImmutableMap.of());

        Aggregate aggregate = Aggregate.builder()
            .connection(
                MongoDbConnection.builder()
                    .uri(Property.ofValue(connectionUri))
                    .build()
            )
            .database(Property.ofValue(DATABASE_NAME))
            .collection(Property.ofValue(COLLECTION_NAME))
            .pipeline(
                Property.ofValue(
                    Arrays.<Map<String, Object>> asList(
                        ImmutableMap.of(
                            "$match", ImmutableMap.of(
                                "quantity", ImmutableMap.of("$gt", 0)
                            )
                        ),
                        ImmutableMap.of(
                            "$addFields", ImmutableMap.of(
                                "totalValue", ImmutableMap.of("$multiply", Arrays.asList("$price", "$quantity"))
                            )
                        ),
                        ImmutableMap.of(
                            "$group", ImmutableMap.of(
                                "_id", "$category",
                                "totalInventoryValue", ImmutableMap.of("$sum", "$totalValue"),
                                "avgPrice", ImmutableMap.of("$avg", "$price"),
                                "products", ImmutableMap.of(
                                    "$push", ImmutableMap.of(
                                        "title", "$title",
                                        "value", "$totalValue"
                                    )
                                )
                            )
                        ),
                        ImmutableMap.of("$sort", ImmutableMap.of("totalInventoryValue", -1))
                    )
                )
            )
            .allowDiskUse(Property.ofValue(true))
            .build();

        Aggregate.Output output = aggregate.run(runContext);

        assertThat(output.getRows(), is(notNullValue()));
        assertThat(output.getSize(), greaterThan(0L));

        Map<String, Object> topCategory = (Map<String, Object>) output.getRows().get(0);
        assertThat(topCategory.get("_id"), is(notNullValue()));
        assertThat(topCategory.get("totalInventoryValue"), is(notNullValue()));
        assertThat(topCategory.get("products"), instanceOf(List.class));
    }

    @SuppressWarnings("unchecked")
    @Test
    void testEmptyPipeline() throws Exception {
        RunContext runContext = runContextFactory.of(ImmutableMap.of());

        Aggregate aggregate = Aggregate.builder()
            .connection(
                MongoDbConnection.builder()
                    .uri(Property.ofValue(connectionUri))
                    .build()
            )
            .database(Property.ofValue(DATABASE_NAME))
            .collection(Property.ofValue(COLLECTION_NAME))
            .pipeline(Property.ofValue(new ArrayList<>()))
            .build();

        Aggregate.Output output = aggregate.run(runContext);

        // Empty pipeline returns all documents
        assertThat(output.getSize(), is(5L));
        assertThat(output.getRows(), hasSize(5));
    }

    @SuppressWarnings("unchecked")
    @Test
    void testWithLookup() throws Exception {
        RunContext runContext = runContextFactory.of(ImmutableMap.of());

        // Create a second collection for lookup
        String ordersCollection = "orders";
        try (MongoClient client = MongoClients.create(connectionUri)) {
            MongoDatabase database = client.getDatabase(DATABASE_NAME);
            MongoCollection<Document> orders = database.getCollection(ordersCollection);

            orders.drop();
            orders.insertMany(
                Arrays.asList(
                    new Document("orderId", 1).append("bookId", 1).append("quantity", 2),
                    new Document("orderId", 2).append("bookId", 1).append("quantity", 1),
                    new Document("orderId", 3).append("bookId", 2).append("quantity", 3),
                    new Document("orderId", 4).append("bookId", 3).append("quantity", 1)
                )
            );
        }

        Aggregate aggregate = Aggregate.builder()
            .connection(
                MongoDbConnection.builder()
                    .uri(Property.ofValue(connectionUri))
                    .build()
            )
            .database(Property.ofValue(DATABASE_NAME))
            .collection(Property.ofValue(COLLECTION_NAME))
            .pipeline(
                Property.ofValue(
                    Arrays.asList(
                        ImmutableMap.of(
                            "$lookup", ImmutableMap.of(
                                "from", ordersCollection,
                                "localField", "_id",
                                "foreignField", "bookId",
                                "as", "orders"
                            )
                        ),
                        ImmutableMap.of(
                            "$project", ImmutableMap.of(
                                "title", 1,
                                "orderCount", ImmutableMap.of("$size", "$orders")
                            )
                        ),
                        ImmutableMap.of(
                            "$match", ImmutableMap.of(
                                "orderCount", ImmutableMap.of("$gt", 0)
                            )
                        ),
                        ImmutableMap.of("$sort", ImmutableMap.of("orderCount", -1))
                    )
                )
            )
            .build();

        Aggregate.Output output = aggregate.run(runContext);

        assertThat(output.getSize(), is(3L));

        Map<String, Object> mostOrdered = (Map<String, Object>) output.getRows().get(0);
        assertThat(mostOrdered.get("title"), is("Book One"));
        assertThat(mostOrdered.get("orderCount"), is(2));
    }

    @SuppressWarnings("unchecked")
    @Test
    void fetchOneReturnsASingleRow() throws Exception {
        var output = Aggregate.builder()
            .connection(MongoDbConnection.builder().uri(Property.ofValue(connectionUri)).build())
            .database(Property.ofValue(DATABASE_NAME))
            .collection(Property.ofValue(COLLECTION_NAME))
            .pipeline(Property.ofValue(List.of(Map.of("$sort", Map.of("_id", 1)))))
            .store(Property.ofValue(FetchType.FETCH_ONE))
            .build()
            .run(runContextFactory.of());

        assertThat(output.getSize(), is(1L));
        assertThat(output.getRows(), is(nullValue()));
        assertThat(output.getRow(), instanceOf(Map.class));
        assertThat(((Map<String, Object>) output.getRow()).get("_id"), is(1));
    }

    @Test
    void extendedJsonObjectIdsWrapObjectIds() throws Exception {
        var id = new ObjectId();
        try (MongoClient client = MongoClients.create(connectionUri)) {
            client.getDatabase(DATABASE_NAME).getCollection(COLLECTION_NAME)
                .insertOne(new Document("_id", id).append("marker", "extended-json"));
        }

        var output = Aggregate.builder()
            .connection(MongoDbConnection.builder().uri(Property.ofValue(connectionUri)).build())
            .database(Property.ofValue(DATABASE_NAME))
            .collection(Property.ofValue(COLLECTION_NAME))
            .pipeline(Property.ofValue(List.of(Map.of("$match", Map.of("marker", "extended-json")))))
            .objectIdFormat(Property.ofValue(MongoDbService.ObjectIdFormat.EXTENDED_JSON))
            .build()
            .run(runContextFactory.of());

        assertThat(output.getSize(), is(1L));
        assertThat(((Map<String, Object>) output.getRows().getFirst()).get("_id"), is(Map.of("$oid", id.toHexString())));
    }

    @Test
    void noneReturnsOnlyTheSize() throws Exception {
        var output = Aggregate.builder()
            .connection(MongoDbConnection.builder().uri(Property.ofValue(connectionUri)).build())
            .database(Property.ofValue(DATABASE_NAME))
            .collection(Property.ofValue(COLLECTION_NAME))
            .pipeline(Property.ofValue(List.of(Map.of("$match", Map.of("status", "available")))))
            .store(Property.ofValue(FetchType.NONE))
            .build()
            .run(runContextFactory.of());

        assertThat(output.getSize(), is(4L));
        assertThat(output.getRows(), is(nullValue()));
        assertThat(output.getRow(), is(nullValue()));
    }

    @Test
    void allowDiskUseFalseIsSentToTheServer() throws Exception {
        assertThat("allowDiskUse was sent as", sentAllowDiskUse(false), is(false));
    }

    @Test
    void allowDiskUseTrueIsSentToTheServer() throws Exception {
        assertThat("allowDiskUse was sent as", sentAllowDiskUse(true), is(true));
    }

    // runs an aggregate with the given allowDiskUse and returns the value the driver actually put on the wire
    private boolean sentAllowDiskUse(boolean allowDiskUse) throws Exception {
        CapturingConnection.clear();
        Aggregate.builder()
            .connection(CapturingConnection.builder().uri(Property.ofValue(connectionUri)).build())
            .database(Property.ofValue(DATABASE_NAME))
            .collection(Property.ofValue(COLLECTION_NAME))
            .pipeline(Property.ofValue(List.of(Map.of("$sort", Map.of("price", 1)))))
            .allowDiskUse(Property.ofValue(allowDiskUse))
            .build()
            .run(runContextFactory.of());

        return CapturingConnection.aggregateCommands.stream()
            .filter(command -> command.containsKey("allowDiskUse"))
            .findFirst()
            .orElseThrow(() -> new AssertionError("no aggregate command carried allowDiskUse"))
            .getBoolean("allowDiskUse")
            .getValue();
    }

    @SuppressWarnings("unchecked")
    @Test
    void testWithMaxTimeMs() throws Exception {
        RunContext runContext = runContextFactory.of(ImmutableMap.of());

        Aggregate aggregate = Aggregate.builder()
            .connection(
                MongoDbConnection.builder()
                    .uri(Property.ofValue(connectionUri))
                    .build()
            )
            .database(Property.ofValue(DATABASE_NAME))
            .collection(Property.ofValue(COLLECTION_NAME))
            .pipeline(
                Property.ofValue(
                    Arrays.asList(
                        ImmutableMap.of("$match", ImmutableMap.of("status", "available"))
                    )
                )
            )
            .maxTimeMs(Property.ofValue(5000)) // 5 seconds timeout
            .batchSize(Property.ofValue(2))
            .build();

        Aggregate.Output output = aggregate.run(runContext);

        assertThat(output.getSize(), is(4L));
        assertThat(output.getRows(), hasSize(4));
    }

    // a connection that records every aggregate and find command the driver sends, so a test can assert what reached the server
    @SuperBuilder
    @NoArgsConstructor
    private static class CapturingConnection extends MongoDbConnection {
        static final List<BsonDocument> aggregateCommands = new CopyOnWriteArrayList<>();
        static final List<BsonDocument> findCommands = new CopyOnWriteArrayList<>();

        static void clear() {
            aggregateCommands.clear();
            findCommands.clear();
        }

        @Override
        MongoClient client(RunContext runContext, CommandListener listener) throws IllegalVariableEvaluationException {
            return MongoClients.create(
                MongoClientSettings.builder(this.clientSettings(runContext))
                    .addCommandListener(listener)
                    .addCommandListener(new CommandListener() {
                        @Override
                        public void commandStarted(CommandStartedEvent event) {
                            switch (event.getCommandName()) {
                                case "aggregate" -> aggregateCommands.add(event.getCommand().clone());
                                case "find" -> findCommands.add(event.getCommand().clone());
                                default -> {
                                }
                            }
                        }
                    })
                    .build()
            );
        }
    }
}