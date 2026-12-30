package io.kestra.plugin.mongodb;

import com.fasterxml.jackson.annotation.JsonInclude;
import org.bson.BsonDocument;
import org.bson.conversions.Bson;
import org.slf4j.Logger;

import com.mongodb.MongoException;
import com.mongodb.MongoWriteConcernException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.result.UpdateResult;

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
import jakarta.annotation.Nullable;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Update or replace MongoDB documents",
    description = """
        Runs MongoDB replaceOne, updateOne, or updateMany on a collection. Defaults to UPDATE_ONE; both filter and document accept BSON maps or strings and are rendered from Flow variables. Requires write access.

        ### Failures
        `UPDATE_MANY` is not atomic: if it fails mid-write (failover, network error, or a failing document such as a duplicate key), some documents may already be updated and the task reports no count.
        Before retrying, check the update is safe to apply twice: `$inc`, `$push` and `$mul` apply again, and an update that changes a field the filter matches on reaches other documents. To make a retry safe, add `"batchId": {"$ne": "{{ execution.id }}"}` to the filter and set `"batchId": "{{ execution.id }}"`.
        With `upsert: true`, don't add that `batchId` filter: after a first attempt that succeeded, the retry no longer matches the document and inserts a second one, or fails with a duplicate key error when the filter sets `_id`.
        Filter on `_id` only and use operators that are safe to repeat, such as `$set` and `$setOnInsert`: the failed attempt may already have inserted the document, and a retry then updates it, so `$inc` counts twice.
        """
)
@Plugin(
    examples = {
        @Example(
            title = "Replace a document.",
            full = true,
            code = """
                id: mongodb_update
                namespace: company.team

                tasks:
                  - id: update
                    type: io.kestra.plugin.mongodb.Update
                    connection:
                      uri: "mongodb://root:example@localhost:27017/?authSource=admin"
                    database: "my_database"
                    collection: "my_collection"
                    operation: "REPLACE_ONE"
                    document:
                      _id:
                        $oid: 60930c39a982931c20ef6cd6
                      name: "John Doe"
                      city: "Paris"
                    filter:
                      _id:
                        $oid: 60930c39a982931c20ef6cd6
                """
        ),
        @Example(
            title = "Update a document.",
            full = true,
            code = """
                id: mongodb_update
                namespace: company.team

                tasks:
                  - id: update
                    type: io.kestra.plugin.mongodb.Update
                    connection:
                      uri: "mongodb://root:example@localhost:27017/?authSource=admin"
                    database: "my_database"
                    collection: "my_collection"
                    filter:
                      _id:
                        $oid: 60930c39a982931c20ef6cd6
                    document: '{"$set": { "tags": ["blue", "green", "red"]}}'
                """
        ),
        @Example(
            title = "Count runs per day, creating the counter on the first run of the day.",
            full = true,
            code = """
                id: mongodb_upsert
                namespace: company.team

                tasks:
                  - id: count_run
                    type: io.kestra.plugin.mongodb.Update
                    connection:
                      uri: "{{ secret('MONGODB_URI') }}"
                    database: "my_database"
                    collection: "counters"
                    filter:
                      _id: "{{ execution.startDate | date('yyyy-MM-dd') }}"
                    document: '{"$inc": {"runs": 1}}'
                    upsert: true
                """
        ),
        @Example(
            title = "Update only the array elements that match a condition.",
            full = true,
            code = """
                id: mongodb_array_filters
                namespace: company.team

                tasks:
                  - id: zero_sku
                    type: io.kestra.plugin.mongodb.Update
                    connection:
                      uri: "{{ secret('MONGODB_URI') }}"
                    database: "my_database"
                    collection: "orders"
                    filter:
                      _id: 1
                    document: '{"$set": {"items.$[i].qty": 0}}'
                    arrayFilters:
                      - i.sku: "a"
                """
        ),
    },
    metrics = {
        @Metric(
            name = "updated.count",
            type = Counter.TYPE,
            unit = "count",
            description = "Number of documents updated in MongoDB"
        )
    }
)
public class Update extends AbstractTask implements RunnableTask<Update.Output> {
    @Schema(
        title = "Update payload or replacement document",
        description = """
            BSON string or map rendered before execution.
            An empty `$set` fails instead of reporting success on a no-op.
            A null map entry is dropped when the flow is parsed; pass a JSON string when a null is needed, for example `'{"$set": {"k": null}}'`.
            """
    )
    @PluginProperty(dynamic = true, group = "main")
    @NotNull
    @JsonInclude(value = JsonInclude.Include.NON_NULL, content = JsonInclude.Include.ALWAYS)
    private Object document;

    @Schema(
        title = "Query filter",
        description = """
            BSON string or map rendered before execution; selects documents to update.
            A null map entry is dropped when the flow is parsed; pass a JSON string when a null is needed, for example `'{"deletedAt": null}'`.
            """
    )
    @PluginProperty(dynamic = true, group = "main")
    @NotNull
    @JsonInclude(value = JsonInclude.Include.NON_NULL, content = JsonInclude.Include.ALWAYS)
    private Object filter;

    @Schema(
        title = "Update operation",
        description = "One of UPDATE_ONE (default), UPDATE_MANY, or REPLACE_ONE."
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Operation> operation = Property.ofValue(Operation.UPDATE_ONE);

    @Schema(
        title = "Insert a document when none matches",
        description = """
            When no document matches `filter`, insert one built from the filter's equality fields and `document`; its `_id` is returned in `upsertedId`.
            Defaults to false.
            A retry after a failure with an unknown outcome may find the document the first attempt inserted (see the task's Failures section).
            """
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Boolean> upsert = Property.ofValue(false);

    @Schema(
        title = "Array filters",
        description = """
            Conditions that select which array elements an `$[identifier]` in `document` updates, as a list of maps or a JSON array string rendered before execution, for example `[{"i.sku": "a"}]` for `{"$set": {"items.$[i].qty": 0}}`.
            Only with UPDATE_ONE and UPDATE_MANY: REPLACE_ONE fails, because a replacement document has no array update operators.
            A null map entry is dropped when the flow is parsed; pass a JSON string when a null is needed, for example `'[{"i.deletedAt": null}]'`.
            """
    )
    @PluginProperty(dynamic = true, group = "advanced")
    @JsonInclude(value = JsonInclude.Include.NON_NULL, content = JsonInclude.Include.ALWAYS)
    private Object arrayFilters;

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
            The write fails if no such index exists.
            """
    )
    @PluginProperty(dynamic = true, group = "advanced")
    private Object hint;

    @Override
    public Update.Output run(RunContext runContext) throws Exception {
        Logger logger = runContext.logger();

        var rOperation = runContext.render(this.operation).as(Operation.class).orElseThrow();

        BsonDocument bsonDocument = MongoDbService.toDocument(runContext, "document", this.document);
        BsonDocument bsonFilter = MongoDbService.toDocument(runContext, "filter", this.filter);
        // An empty $set can come from a null dropped in core, so fail instead of a silent no-op.
        if (bsonDocument.containsKey("$set") && bsonDocument.get("$set").isDocument() && bsonDocument.getDocument("$set").isEmpty()) {
            throw new IllegalArgumentException("`$set` must not be empty: it changes nothing and can come from a dropped null. Pass `document` as a JSON string when a null is needed, for example '{\"$set\": {\"k\": null}}'.");
        }

        var rUpsert = runContext.render(this.upsert).as(Boolean.class).orElse(false);
        var rArrayFilters = MongoDbService.toDocumentList(runContext, "arrayFilters", this.arrayFilters);
        if (rArrayFilters != null && Operation.REPLACE_ONE.equals(rOperation)) {
            throw new IllegalArgumentException("`arrayFilters` can't be used with REPLACE_ONE: a replacement document has no array update operators. Use UPDATE_ONE or UPDATE_MANY.");
        }
        var rCollation = MongoDbService.toCollation(runContext, "collation", this.collation);
        var rHint = MongoDbService.toHint(runContext, "hint", this.hint);

        try (MongoClient client = this.client(runContext)) {
            MongoCollection<Bson> collection = this.collection(runContext, client);

            UpdateResult updateResult;
            try {
                if (Operation.REPLACE_ONE.equals(rOperation)) {
                    var options = new ReplaceOptions().upsert(rUpsert).collation(rCollation);
                    MongoDbService.applyHint(rHint, options::hintString, options::hint);
                    updateResult = collection.replaceOne(bsonFilter, bsonDocument, options);
                } else {
                    var options = new UpdateOptions().upsert(rUpsert).collation(rCollation).arrayFilters(rArrayFilters);
                    MongoDbService.applyHint(rHint, options::hintString, options::hint);
                    if (Operation.UPDATE_ONE.equals(rOperation)) {
                        updateResult = collection.updateOne(bsonFilter, bsonDocument, options);
                    } else {
                        updateResult = collection.updateMany(bsonFilter, bsonDocument, options);
                    }
                }
            } catch (MongoWriteConcernException e) {
                // applied on the primary, only the write concern failed; WriteConcernResult has no nModified, so modifiedCount stays null (see AbstractLoad)
                var writeConcernResult = e.getWriteResult();
                throw new RunnableTaskException(
                    MongoDbService.writeConcernErrorMessage(e),
                    e,
                    Output.builder()
                        .wasAcknowledged(true)
                        .matchedCount((long) writeConcernResult.getCount())
                        .upsertedId(writeConcernResult.getUpsertedId() != null ? MongoDbService.toIdString(writeConcernResult.getUpsertedId()) : null)
                        .build()
                );
            } catch (MongoException e) {
                var many = Operation.UPDATE_MANY.equals(rOperation);
                var cause = MongoDbService.unknownWriteOutcome(e, many);
                if (cause == null) {
                    throw MongoDbService.withClosedConnectionHint(e);
                }

                // no outputs or metrics: there is no count to report, and a zero would read as "nothing was applied"
                throw MongoDbService.unknownWriteOutcomeError(
                    rOperation,
                    cause,
                    many ? "it's unknown how many documents were updated; some may have been modified" : "it's unknown whether the document was updated",
                    "Check that the update is safe to apply twice before retrying (see the task's Failures section)",
                    e
                );
            }

            logger.debug("Updating doc: {} with filter: {}", bsonDocument, bsonFilter);

            // a w=0 result has no counts or upserted id, every getter on it throws
            var acknowledged = updateResult.wasAcknowledged();

            if (acknowledged) {
                runContext.metric(
                    Counter.of(
                        "updated.count", updateResult.getModifiedCount(),
                        "database", collection.getNamespace().getDatabaseName(),
                        "collection", collection.getNamespace().getCollectionName()
                    )
                );
            }

            return Output.builder()
                .upsertedId(acknowledged && updateResult.getUpsertedId() != null ? MongoDbService.toIdString(updateResult.getUpsertedId()) : null)
                .wasAcknowledged(acknowledged)
                .matchedCount(acknowledged ? updateResult.getMatchedCount() : null)
                .modifiedCount(acknowledged ? updateResult.getModifiedCount() : null)
                .build();
        }
    }

    public enum Operation {
        REPLACE_ONE,
        UPDATE_ONE,
        UPDATE_MANY
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Upserted document id",
            description = """
                Null unless MongoDB created a document during the write. Otherwise the `_id` of that document, as a string:
                - ObjectId: its hex string
                - String: as is
                - Int32, Int64, Double or Decimal128: the number
                - UUID (Binary subtype 4): its canonical string
                - any other type, including a legacy UUID (Binary subtype 3) or a document: its relaxed MongoDB Extended JSON, such as `{"a": 1}`

                Always null for unacknowledged writes (`w=0`), which have no id to report."""
        )
        @Nullable
        private String upsertedId;

        @Schema(
            title = "Whether the write was acknowledged"
        )
        private Boolean wasAcknowledged;

        @Schema(
            title = "The number of documents matched by the query",
            description = "Null for unacknowledged writes (`w=0`), which have no counts to report."
        )
        private final Long matchedCount;

        @Schema(
            title = "The number of documents modified by the update",
            description = """
                Null for unacknowledged writes (`w=0`), which have no counts to report, and on a write concern error,
                where the driver reports only a matched count and not how many documents were modified."""
        )
        private final Long modifiedCount;
    }
}
