package io.kestra.plugin.mongodb;

import java.io.*;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.commons.lang3.tuple.Pair;
import org.bson.BsonDocument;
import org.bson.conversions.Bson;
import org.slf4j.Logger;

import com.mongodb.client.AggregateIterable;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.FileSerde;
import io.kestra.core.serializers.JacksonMapper;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;
import reactor.core.publisher.Flux;

import static io.kestra.core.utils.Rethrow.throwConsumer;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Run an aggregation pipeline",
    description = """
        Executes a MongoDB aggregation pipeline on a collection. Pipeline stages are rendered from Flow variables as BSON documents. Allows disk use by default, caps server execution at 60s and batches 1000 docs.
        Results are fetched into the outputs by default. Use `store: STORE` for large results, which writes them to internal storage.
        A pipeline whose last stage is `$out` or `$merge` writes to its target collection on the server and is not read back: `rows`, `row` and `uri` stay empty and `size` is 0 whatever `store` is set to.
        """
)
@Plugin(
    examples = {
        @Example(
            full = true,
            title = "Simple aggregation pipeline to group and sum data",
            code = """
                id: mongodb_aggregate
                namespace: company.team

                tasks:
                  - id: aggregate
                    type: io.kestra.plugin.mongodb.Aggregate
                    connection:
                      uri: "mongodb://root:example@localhost:27017/?authSource=admin"
                    database: "my_database"
                    collection: "sales"
                    pipeline:
                      - $match:
                          status: "active"
                      - $group:
                          _id: "$category"
                          total:
                            $sum: "$amount"
                          count:
                            $sum: 1
                      - $sort:
                          total: -1
                """
        ),
        @Example(
            full = true,
            title = "Complex aggregation with lookup and data transformation",
            code = """
                id: mongodb_complex_aggregate
                namespace: company.team

                tasks:
                  - id: aggregate_with_lookup
                    type: io.kestra.plugin.mongodb.Aggregate
                    connection:
                      uri: "mongodb://root:example@localhost:27017/?authSource=admin"
                    database: "my_database"
                    collection: "users"
                    pipeline:
                      - $lookup:
                          from: "orders"
                          localField: "_id"
                          foreignField: "userId"
                          as: "userOrders"
                      - $addFields:
                          totalOrders:
                            $size: "$userOrders"
                          totalSpent:
                            $sum: "$userOrders.amount"
                      - $project:
                          name: 1
                          email: 1
                          totalOrders: 1
                          totalSpent: 1
                      - $match:
                          totalOrders:
                            $gt: 0
                    allowDiskUse: true
                    maxTimeMs: 30000
                """
        )
    },
    metrics = {
        @Metric(
            name = "records",
            type = Counter.TYPE,
            unit = "count",
            description = "Number of documents returned by the aggregation pipeline"
        )
    }
)
public class Aggregate extends AbstractTask implements RunnableTask<Aggregate.Output> {
    @Schema(
        title = "Aggregation pipeline",
        description = """
            List of stages as a BSON string or a map list, rendered once before execution.
            Values that come from data (inputs, outputs, documents) are kept as literal text and are not evaluated again as expressions.
            A null inside a map stage is dropped when the flow is parsed.
            Pass the pipeline as a JSON string when a stage needs a null, for example `[{"$match": {"k": null}}]`.
            """
    )
    @NotNull
    Property<List<Map<String, Object>>> pipeline;

    @Schema(
        title = "Allow disk use",
        description = "Enables server-side temp files when a stage exceeds 100 MB; defaults to true."
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Boolean> allowDiskUse = Property.ofValue(true);

    @Schema(
        title = "Max execution time (ms)",
        description = "Server-side limit for the pipeline; defaults to 60000."
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Integer> maxTimeMs = Property.ofValue((int) Duration.ofSeconds(60).toMillis());

    @Schema(
        title = "Cursor batch size",
        description = "Documents returned per batch; defaults to 1000."
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Integer> batchSize = Property.ofValue(1000);

    @Schema(
        title = "Result handling",
        description = """
            FETCH returns all rows in `rows`, FETCH_ONE a single row in `row`, NONE only the `size`, STORE writes an Ion file to internal storage. Defaults to FETCH.
            FETCH holds every row in memory and saves it in the execution. Use STORE for large results: Kestra rejects task results above `kestra.queue.message-protection.limit` (1 MiB by default since 2.0), and the task logs a warning when the rows pass 1 MiB.
            Ignored when the pipeline ends with `$out` or `$merge`: nothing is read back from the target collection.
            """
    )
    @Builder.Default
    @PluginProperty(group = "destination")
    private Property<FetchType> store = Property.ofValue(FetchType.FETCH);

    @Schema(
        title = "ObjectId format",
        description = """
            HEX returns ObjectIds as bare hex strings, as before. EXTENDED_JSON returns them as $oid wrappers, which Load writes back as ObjectIds, so an Aggregate with store: STORE followed by Load keeps the type.
            Under EXTENDED_JSON, rows[0]._id becomes a map with $oid, for example {"$oid": "60930c39a982931c20ef6cd6"}.
            Defaults to HEX.
            """
    )
    @Builder.Default
    @PluginProperty(group = "processing")
    private Property<MongoDbService.ObjectIdFormat> objectIdFormat = Property.ofValue(MongoDbService.ObjectIdFormat.HEX);

    List<Map<String, Object>> renderedStages(RunContext runContext) throws Exception {
        // Property.toString() can print a held list as [{ $match=... }]; convertValue writes the expression.
        var raw = JacksonMapper.ofJson().convertValue(this.pipeline, String.class);
        if (raw != null) {
            raw = raw.trim();
            if (raw.startsWith("[")) {
                var stages = new ArrayList<Map<String, Object>>();
                for (var stage : MongoDbService.readMapList(raw)) {
                    stages.add(runContext.render(stage));
                }
                return stages;
            }
        }
        return runContext.render(this.pipeline).asList(Map.class);
    }

    @Override
    public Aggregate.Output run(RunContext runContext) throws Exception {
        Logger logger = runContext.logger();

        try (MongoClient client = this.client(runContext)) {
            MongoCollection<BsonDocument> collection = this.collection(runContext, client, BsonDocument.class);

            List<Bson> pipelineStages = new ArrayList<>();
            Map<String, Object> lastStage = null;
            if (this.pipeline != null) {
                for (var stage : this.renderedStages(runContext)) {
                    var bsonStage = MongoDbService.toDocument(stage);
                    pipelineStages.add(bsonStage);
                    lastStage = stage;
                    logger.debug("Pipeline stage: {}", bsonStage);
                }
            }

            AggregateIterable<BsonDocument> aggregate = collection.aggregate(pipelineStages);

            // send both true and false: the server defaults allowDiskUseByDefault to true since 8.0, so a false
            // must reach it for the in-memory limit to be enforced
            Boolean allowDisk = runContext.render(this.allowDiskUse).as(Boolean.class).orElse(true);
            aggregate.allowDiskUse(allowDisk);

            Integer maxTime = runContext.render(this.maxTimeMs).as(Integer.class).orElse(60000);
            if (maxTime > 0) {
                aggregate.maxTime(maxTime, java.util.concurrent.TimeUnit.MILLISECONDS);
            }

            Integer batch = runContext.render(this.batchSize).as(Integer.class).orElse(1000);
            if (batch > 0) {
                aggregate.batchSize(batch);
            }

            Output.OutputBuilder outputBuilder = Output.builder();

            var rObjectIdFormat = runContext.render(this.objectIdFormat)
                .as(MongoDbService.ObjectIdFormat.class)
                .orElse(MongoDbService.ObjectIdFormat.HEX);

            if (writesToCollection(lastStage)) {
                // $out and $merge write server-side; iterating the result would make the driver read the whole
                // target collection back, so run the pipeline with toCollection() and return no rows
                aggregate.toCollection();
                logger.info("Pipeline ends with {}: results were written to the target collection and not read back", lastStage.keySet().iterator().next());
                outputBuilder.size(0L);
            } else {
                switch (runContext.render(this.store).as(FetchType.class).orElse(FetchType.FETCH)) {
                    case FETCH:
                        var fetch = this.fetch(aggregate, rObjectIdFormat, logger);
                        outputBuilder
                            .rows(fetch.getLeft())
                            .size(fetch.getRight());
                        break;

                    case FETCH_ONE:
                        Object row = this.fetchOne(aggregate, rObjectIdFormat);
                        outputBuilder
                            .row(row)
                            .size(row == null ? 0L : 1L);
                        break;

                    case STORE:
                        Pair<URI, Long> store = this.store(runContext, aggregate, rObjectIdFormat);
                        outputBuilder
                            .uri(store.getLeft())
                            .size(store.getRight());
                        break;

                    case NONE:
                        // run the pipeline but return only the number of documents it produced
                        outputBuilder.size(this.count(aggregate));
                        break;
                }
            }

            Output output = outputBuilder.build();

            runContext.metric(
                Counter.of(
                    "records", output.getSize(),
                    "database", collection.getNamespace().getDatabaseName(),
                    "collection", collection.getNamespace().getCollectionName()
                )
            );

            return output;
        }
    }

    static boolean writesToCollection(Map<String, ?> lastStage) {
        return lastStage != null
            && lastStage.size() == 1
            && (lastStage.containsKey("$out") || lastStage.containsKey("$merge"));
    }

    private Pair<URI, Long> store(RunContext runContext, AggregateIterable<BsonDocument> documents, MongoDbService.ObjectIdFormat objectIdFormat) throws IOException {
        File tempFile = runContext.workingDir().createTempFile(".ion").toFile();

        try (var output = new BufferedOutputStream(new FileOutputStream(tempFile), FileSerde.BUFFER_SIZE)) {
            var flux = Flux.fromIterable(documents).map(document -> MongoDbService.map(document.toBsonDocument(), objectIdFormat));
            Long count = FileSerde.writeAll(output, flux).block();

            return Pair.of(
                runContext.storage().putFile(tempFile),
                count
            );
        }
    }

    private Pair<List<Object>, Long> fetch(AggregateIterable<BsonDocument> documents, MongoDbService.ObjectIdFormat objectIdFormat, Logger logger) throws IOException {
        List<Object> result = new ArrayList<>();
        AtomicLong count = new AtomicLong();
        var outputsSize = new OutputsSize();

        documents
            .forEach(throwConsumer(bsonDocument ->
            {
                count.incrementAndGet();
                var row = MongoDbService.map(bsonDocument.toBsonDocument(), objectIdFormat);
                outputsSize.add(row);
                result.add(row);
            }));

        outputsSize.warnIfLarge(logger, count.get(), "store: STORE");

        return Pair.of(
            result,
            count.get()
        );
    }

    private Object fetchOne(AggregateIterable<BsonDocument> documents, MongoDbService.ObjectIdFormat objectIdFormat) {
        var first = documents.first();
        return first == null ? null : MongoDbService.map(first.toBsonDocument(), objectIdFormat);
    }

    private long count(AggregateIterable<BsonDocument> documents) {
        AtomicLong count = new AtomicLong();
        documents.forEach(document -> count.incrementAndGet());
        return count.get();
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Aggregation rows",
            description = "Present when result handling is FETCH."
        )
        private List<Object> rows;

        @Schema(
            title = "A single aggregation row",
            description = "Present when result handling is FETCH_ONE."
        )
        private Object row;

        @Schema(
            title = "Documents returned"
        )
        private Long size;

        @Schema(
            title = "Stored result URI",
            description = "Internal storage URI when result handling is STORE."
        )
        private URI uri;
    }
}
