package io.kestra.plugin.mongodb;

import java.util.Map;

import com.fasterxml.jackson.annotation.JsonInclude;
import org.bson.BsonDocument;
import org.bson.conversions.Bson;
import org.slf4j.Logger;

import com.mongodb.MongoException;
import com.mongodb.MongoWriteConcernException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.DeleteOptions;
import com.mongodb.client.result.DeleteResult;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.runners.RunContext;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Delete documents from MongoDB",
    description = """
        Runs deleteOne (default) or deleteMany on a collection. Filter supports BSON strings or maps rendered from Flow variables.

        ### Failures
        `DELETE_MANY` is not atomic: if it fails mid-write, some documents may already be deleted and the task reports no count. A retry with the same filter deletes the rest. Retry a `DELETE_ONE` only when its filter matches a single document, such as on `_id`.
        """
)
@Plugin(
    examples = {
        @Example(
            full = true,
            code = """
                id: mongodb_delete
                namespace: company.team

                tasks:
                  - id: delete
                    type: io.kestra.plugin.mongodb.Delete
                    connection:
                      uri: "mongodb://root:example@localhost:27017/?authSource=admin"
                    database: "my_database"
                    collection: "my_collection"
                    operation: "DELETE_ONE"
                    filter:
                      _id:
                        $oid: 60930c39a982931c20ef6cd6
                """
        ),
        @Example(
            title = "Delete a user by email regardless of case.",
            full = true,
            code = """
                id: mongodb_delete_collation
                namespace: company.team

                tasks:
                  - id: delete
                    type: io.kestra.plugin.mongodb.Delete
                    connection:
                      uri: "{{ secret('MONGODB_URI') }}"
                    database: "my_database"
                    collection: "users"
                    filter:
                      email: "alice@example.com"
                    collation:
                      locale: en
                      strength: 2
                """
        ),
    },
    metrics = {
        @Metric(
            name = "deleted.count",
            type = Counter.TYPE,
            unit = "count",
            description = "Number of documents deleted from the MongoDB collection"
        )
    }
)
public class Delete extends AbstractTask implements RunnableTask<Delete.Output> {
    @Schema(
        title = "Query filter",
        description = """
            BSON string or map rendered before execution.
            Required with DELETE_MANY: an empty map filter fails, set `filter: '{}'` (string) to delete every document in the collection.
            A null map entry is dropped when the flow is parsed; pass a JSON string when a null is needed, for example `'{"deletedAt": null}'`.
            """
    )
    @PluginProperty(dynamic = true, group = "processing")
    @JsonInclude(value = JsonInclude.Include.NON_NULL, content = JsonInclude.Include.ALWAYS)
    private Object filter;

    @Schema(
        title = "Delete operation",
        description = "DELETE_ONE (default) or DELETE_MANY."
    )
    @Builder.Default
    @NotNull
    @PluginProperty(group = "advanced")
    private Property<Operation> operation = Property.ofValue(Operation.DELETE_ONE);

    @Schema(
        title = "Collation",
        description = """
            Language rules for comparing strings in `filter`, as a map or a JSON string rendered before execution, for example `{locale: en, strength: 2}` to match regardless of case.
            Supported fields: `locale`, `caseLevel`, `caseFirst`, `strength`, `numericOrdering`, `alternate`, `maxVariable`, `normalization` and `backwards`, as in `Bulk`; any other field fails.
            A rendered string such as `"2"` is accepted for `strength`, and `"true"` or `"false"` for the boolean fields, so they can come from an expression.
            """
    )
    @PluginProperty(dynamic = true, group = "advanced")
    private Object collation;

    @Schema(
        title = "Index hint",
        description = """
            Index MongoDB must use to find the documents: an index name such as `email_1`, or a key pattern as a map or a JSON string, for example `{"email": 1}`.
            The delete fails if no such index exists.
            """
    )
    @PluginProperty(dynamic = true, group = "advanced")
    private Object hint;

    @Override
    public Delete.Output run(RunContext runContext) throws Exception {
        Logger logger = runContext.logger();

        var rOperation = runContext.render(this.operation).as(Operation.class).orElseThrow();
        if (this.filter == null && Operation.DELETE_MANY.equals(rOperation)) {
            throw new IllegalArgumentException("`filter` is required with DELETE_MANY: set `filter: '{}'` to delete every document in the collection.");
        }

        BsonDocument bsonFilter = MongoDbService.toDocument(runContext, "filter", this.filter);
        // An empty map can come from a null dropped in core, so only the string form may delete everything.
        if (Operation.DELETE_MANY.equals(rOperation) && this.filter instanceof Map && bsonFilter.isEmpty()) {
            throw new IllegalArgumentException("`filter` must not be an empty map with DELETE_MANY: it deletes every document and can come from a dropped null. Set `filter: '{}'` to delete every document in the collection.");
        }

        var rCollation = MongoDbService.toCollation(runContext, "collation", this.collation);
        var rHint = MongoDbService.toHint(runContext, "hint", this.hint);
        var options = new DeleteOptions().collation(rCollation);
        MongoDbService.applyHint(rHint, options::hintString, options::hint);

        try (MongoClient client = this.client(runContext)) {
            MongoCollection<Bson> collection = this.collection(runContext, client);

            DeleteResult deleteResult;
            try {
                if (Operation.DELETE_ONE.equals(rOperation)) {
                    deleteResult = collection.deleteOne(bsonFilter, options);
                } else {
                    deleteResult = collection.deleteMany(bsonFilter, options);
                }
            } catch (MongoWriteConcernException e) {
                // applied on the primary, only the write concern failed; keep the count so the task does not fail empty (see AbstractLoad)
                throw new RunnableTaskException(
                    MongoDbService.writeConcernErrorMessage(e),
                    e,
                    Output.builder()
                        .wasAcknowledged(true)
                        .deletedCount((long) e.getWriteResult().getCount())
                        .build()
                );
            } catch (MongoException e) {
                var many = Operation.DELETE_MANY.equals(rOperation);
                var cause = MongoDbService.unknownWriteOutcome(e, many);
                if (cause == null) {
                    throw MongoDbService.withClosedConnectionHint(e);
                }

                // no outputs or metrics: there is no count to report, and a zero would read as "nothing was deleted"
                throw MongoDbService.unknownWriteOutcomeError(
                    rOperation,
                    cause,
                    many ? "it's unknown how many documents were deleted" : "it's unknown whether the document was deleted",
                    many
                        ? "A retry with the same filter deletes only the documents that are left"
                        : "Retry only if the filter matches at most one document, or the retry can delete a second one (see the task's Failures section)",
                    e
                );
            }

            logger.debug("Delete doc with filter: {}", bsonFilter);

            // a w=0 result has no count, getDeletedCount() throws on it
            var acknowledged = deleteResult.wasAcknowledged();

            if (acknowledged) {
                runContext.metric(
                    Counter.of(
                        "deleted.count", deleteResult.getDeletedCount(),
                        "database", collection.getNamespace().getDatabaseName(),
                        "collection", collection.getNamespace().getCollectionName()
                    )
                );
            }

            return Output.builder()
                .wasAcknowledged(acknowledged)
                .deletedCount(acknowledged ? deleteResult.getDeletedCount() : null)
                .build();
        }
    }

    public enum Operation {
        DELETE_ONE,
        DELETE_MANY
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Whether the write was acknowledged"
        )
        private Boolean wasAcknowledged;

        @Schema(
            title = "Documents deleted",
            description = "Null for unacknowledged writes (`w=0`), which have no counts to report."
        )
        private final Long deletedCount;
    }
}
