package io.kestra.plugin.mongodb;

import java.io.*;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

import org.apache.commons.lang3.tuple.Pair;
import org.bson.BsonDocument;
import org.slf4j.Logger;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.mongodb.MongoException;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.FileSerde;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;
import lombok.experimental.SuperBuilder;
import reactor.core.publisher.Flux;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Query documents from MongoDB",
    description = """
        Executes find on a collection with optional projection, sort, skip, and limit. Filter/projection/sort accept BSON strings or maps rendered from Flow variables.
        Results are fetched in-memory into the outputs by default. Set `store` to true for large results, which writes them as Ion to internal storage.
        """
)
@Plugin(
    examples = {
        @Example(
            full = true,
            code = """
                id: mongodb_find
                namespace: company.team

                tasks:
                  - id: find
                    type: io.kestra.plugin.mongodb.Find
                    connection:
                      uri: "mongodb://root:example@localhost:27017/?authSource=admin"
                    database: "my_database"
                    collection: "my_collection"
                    filter:
                      _id:
                        $oid: 60930c39a982931c20ef6cd6
                """
        ),
        @Example(
            full = true,
            title = "Find documents in MongoDB based on a filter condition using [MongoDB Query Language](https://www.mongodb.com/docs/manual/tutorial/query-documents/).",
            code = """
                id: filter_mongodb
                namespace: company.team

                tasks:
                  - id: filter
                    type: io.kestra.plugin.mongodb.Find
                    connection:
                      uri: mongodb://host.docker.internal:27017/
                    database: local
                    collection: pokemon
                    store: true
                    filter:
                      base_experience:
                        $gt: 100
                """
        )
    },
    metrics = {
        @Metric(
            name = "records",
            type = Counter.TYPE,
            unit = "count",
            description = "Number of documents fetched from MongoDB"
        )
    }
)
public class Find extends AbstractTask implements RunnableTask<Find.Output> {
    @Schema(
        title = "Query filter",
        description = """
            BSON string or map rendered before execution.
            A null map entry is dropped when the flow is parsed; pass a JSON string when a null is needed, for example `'{"deletedAt": null}'`.
            """
    )
    @PluginProperty(dynamic = true, group = "processing")
    @JsonInclude(value = JsonInclude.Include.NON_NULL, content = JsonInclude.Include.ALWAYS)
    private Object filter;

    @Schema(
        title = "Projection",
        description = """
            BSON string or map selecting fields to return.
            A null map entry is dropped when the flow is parsed; pass a JSON string when a null is needed.
            """
    )
    @PluginProperty(dynamic = true, group = "connection")
    @JsonInclude(value = JsonInclude.Include.NON_NULL, content = JsonInclude.Include.ALWAYS)
    private Object projection;

    @Schema(
        title = "Sort",
        description = """
            BSON string or map defining sort order.
            A null map entry is dropped when the flow is parsed; pass a JSON string when a null is needed.
            """
    )
    @PluginProperty(dynamic = true, group = "processing")
    @JsonInclude(value = JsonInclude.Include.NON_NULL, content = JsonInclude.Include.ALWAYS)
    private Object sort;

    @Schema(
        title = "Limit",
        description = "Maximum documents returned."
    )
    @PluginProperty(group = "processing")
    private Property<Integer> limit;

    @Schema(
        title = "Skip",
        description = "Documents to skip before returning results."
    )
    @PluginProperty(group = "advanced")
    private Property<Integer> skip;

    @Schema(
        title = "Store results",
        description = """
            When true, writes the results as Ion to internal storage and returns their URI. When false, the default, returns every document in `rows`, held in memory and saved in the execution.
            Keep false for small results: Kestra rejects task results above `kestra.queue.message-protection.limit` (1 MiB by default since 2.0), and the task logs a warning when the rows pass 1 MiB.
            """
    )
    @Builder.Default
    @PluginProperty(group = "destination")
    private Property<Boolean> store = Property.ofValue(false);

    @Schema(
        title = "ObjectId format",
        description = """
            HEX returns ObjectIds as bare hex strings, as before. EXTENDED_JSON returns them as $oid wrappers, which Load writes back as ObjectIds, so a Find with store: true followed by Load keeps the type.
            Under EXTENDED_JSON, rows[0]._id becomes a map with $oid, for example {"$oid": "60930c39a982931c20ef6cd6"}.
            Defaults to HEX.
            """
    )
    @Builder.Default
    @PluginProperty(group = "processing")
    private Property<MongoDbService.ObjectIdFormat> objectIdFormat = Property.ofValue(MongoDbService.ObjectIdFormat.HEX);

    @Override
    public Find.Output run(RunContext runContext) throws Exception {
        try (MongoClient client = this.client(runContext)) {
            return run(runContext, client, mongoCursor ->
            {
            }, QueryHook.NONE);
        } catch (MongoException e) {
            throw MongoDbService.withClosedConnectionHint(e);
        }
    }

    /**
     * Runs the find with a caller-provided client, publishing the active query cursor to {@code cursorListener}.
     *
     * <p>
     * This allows a polling trigger to retain the in-flight cursor for {@code kill()} without duplicating
     * the query logic. Publishing the cursor enables best-effort cleanup: closing it requests driver
     * teardown of the cursor, but an already in-flight getMore()/network read may continue until it returns;
     * this does not guarantee interruption of a genuinely wedged server or network read.
     *
     * <p>
     * {@code queryHook} receives the rendered filter and sort and every returned document, so the trigger can
     * apply its watermark without rendering anything a second time.
     */
    Output run(RunContext runContext, MongoClient client, Consumer<MongoCursor<BsonDocument>> cursorListener, QueryHook queryHook) throws Exception {
        Logger logger = runContext.logger();

        MongoCollection<BsonDocument> collection = this.collection(runContext, client, BsonDocument.class);

        BsonDocument bsonFilter = queryHook.filter(MongoDbService.toDocument(runContext, "filter", this.filter));
        logger.debug("Find: {}", bsonFilter);

        FindIterable<BsonDocument> find = collection.find(bsonFilter);

        if (this.projection != null) {
            find.projection(queryHook.projection(MongoDbService.toDocument(runContext, "projection", this.projection)));
        }

        var bsonSort = queryHook.sort(this.sort != null ? MongoDbService.toDocument(runContext, "sort", this.sort) : null);
        if (bsonSort != null) {
            find.sort(bsonSort);
        }

        if (runContext.render(this.limit).as(Integer.class).isPresent()) {
            find.limit(runContext.render(this.limit).as(Integer.class).get());
        }

        if (runContext.render(this.skip).as(Integer.class).isPresent()) {
            find.skip(runContext.render(this.skip).as(Integer.class).get());
        }

        Output.OutputBuilder builder = Output.builder();

        var rObjectIdFormat = runContext.render(this.objectIdFormat)
            .as(MongoDbService.ObjectIdFormat.class)
            .orElse(MongoDbService.ObjectIdFormat.HEX);

        if (runContext.render(this.store).as(Boolean.class).orElseThrow()) {
            Pair<URI, Long> store = this.store(runContext, find, cursorListener, queryHook, rObjectIdFormat);

            builder
                .uri(store.getLeft())
                .size(store.getRight());
        } else {
            var fetch = this.fetch(find, cursorListener, queryHook, rObjectIdFormat, logger);

            builder
                .rows(fetch.getLeft())
                .size(fetch.getRight());
        }

        Output output = builder
            .build();

        runContext.metric(
            Counter.of(
                "records", output.getSize(),
                "database", collection.getNamespace().getDatabaseName(),
                "collection", collection.getNamespace().getCollectionName()
            )
        );

        return output;
    }

    private Pair<URI, Long> store(RunContext runContext, FindIterable<BsonDocument> documents, Consumer<MongoCursor<BsonDocument>> cursorListener, QueryHook queryHook, MongoDbService.ObjectIdFormat objectIdFormat) throws IOException {
        File tempFile = runContext.workingDir().createTempFile(".ion").toFile();

        try (
            var output = new BufferedOutputStream(new FileOutputStream(tempFile), FileSerde.BUFFER_SIZE);
            MongoCursor<BsonDocument> mongoCursor = documents.cursor()
        ) {
            cursorListener.accept(mongoCursor);
            var flux = Flux.fromIterable((Iterable<BsonDocument>) () -> mongoCursor)
                .map(document ->
                {
                    queryHook.document(document);
                    return MongoDbService.map(document.toBsonDocument(), objectIdFormat);
                });
            Long count = FileSerde.writeAll(output, flux).block();

            return Pair.of(
                runContext.storage().putFile(tempFile),
                count
            );
        }
    }

    private Pair<ArrayList<Object>, Long> fetch(FindIterable<BsonDocument> documents, Consumer<MongoCursor<BsonDocument>> cursorListener, QueryHook queryHook, MongoDbService.ObjectIdFormat objectIdFormat, Logger logger)
        throws IOException {
        ArrayList<Object> result = new ArrayList<>();
        AtomicLong count = new AtomicLong();
        var outputsSize = new OutputsSize();

        try (MongoCursor<BsonDocument> mongoCursor = documents.cursor()) {
            cursorListener.accept(mongoCursor);
            while (mongoCursor.hasNext()) {
                BsonDocument bsonDocument = mongoCursor.next();
                queryHook.document(bsonDocument);
                count.incrementAndGet();
                var row = MongoDbService.map(bsonDocument.toBsonDocument(), objectIdFormat);
                outputsSize.add(row);
                result.add(row);
            }
        }

        outputsSize.warnIfLarge(logger, count.get(), "store: true");

        return Pair.of(
            result,
            count.get()
        );
    }

    /**
     * Lets a caller narrow the rendered query and see each returned document before it is mapped.
     */
    interface QueryHook {
        QueryHook NONE = new QueryHook() {
        };

        default BsonDocument filter(BsonDocument filter) {
            return filter;
        }

        // null means no sort
        default BsonDocument sort(BsonDocument sort) {
            return sort;
        }

        default BsonDocument projection(BsonDocument projection) {
            return projection;
        }

        default void document(BsonDocument document) {
        }
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Result rows",
            description = "Present when store is false."
        )
        private List<Object> rows;

        @Schema(
            title = "Rows fetched"
        )
        private Long size;

        @Schema(
            title = "Stored result URI",
            description = "Internal storage URI when store is true."
        )
        private URI uri;
    }
}
