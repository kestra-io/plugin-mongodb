package io.kestra.plugin.mongodb;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import org.bson.BsonBinaryWriter;
import org.bson.BsonBinaryWriterSettings;
import org.bson.BsonDocument;
import org.bson.BsonMaximumSizeExceededException;
import org.bson.BsonWriterSettings;
import org.bson.FieldNameValidator;
import org.bson.codecs.BsonDocumentCodec;
import org.bson.codecs.EncoderContext;
import org.bson.codecs.configuration.CodecConfigurationException;
import org.bson.codecs.configuration.CodecRegistry;
import org.bson.conversions.Bson;
import org.bson.io.BasicOutputBuffer;
import org.slf4j.Logger;

import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoClientSettings;
import com.mongodb.bulk.BulkWriteResult;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.DeleteManyModel;
import com.mongodb.client.model.DeleteOneModel;
import com.mongodb.client.model.InsertOneModel;
import com.mongodb.client.model.ReplaceOneModel;
import com.mongodb.client.model.UpdateManyModel;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.model.WriteModel;
import com.mongodb.connection.ServerDescription;

import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.FileSerde;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;
import reactor.core.publisher.Flux;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class AbstractLoad extends AbstractTask implements RunnableTask<AbstractLoad.Output> {
    private static final byte[] UTF8_BOM = { (byte) 0xEF, (byte) 0xBB, (byte) 0xBF };

    @Schema(
        title = "Source file",
        description = "Path in internal storage (kestra://...) containing BSON or JSON documents to stream into MongoDB."
    )
    @NotNull
    @PluginProperty(internalStorageURI = true, group = "main")
    private Property<String> from;

    @Schema(
        title = "Bulk chunk size",
        description = "Number of write models sent per bulkWrite call; defaults to 1000. Must be at least 1."
    )
    @Builder.Default
    @PluginProperty(group = "execution")
    private Property<@Min(1) Integer> chunk = Property.ofValue(1000);

    abstract protected Flux<WriteModel<Bson>> source(RunContext runContext, InputStream inputStream) throws Exception;

    @Override
    public Output run(RunContext runContext) throws Exception {
        Logger logger = runContext.logger();
        URI from = new URI(runContext.render(this.from).as(String.class).orElseThrow());

        // guards a null chunk; core validation rejects values below 1 on render
        var rChunk = runContext.render(this.chunk).as(Integer.class).orElse(null);
        if (rChunk == null || rChunk < 1) {
            throw new IllegalArgumentException("Invalid `chunk` value (" + rChunk + "): chunk must be at least 1");
        }

        try (
            MongoClient client = this.client(runContext);
            InputStream inputStream = new BufferedInputStream(runContext.storage().getFile(from), FileSerde.BUFFER_SIZE)
        ) {
            MongoCollection<Bson> collection = this.collection(runContext, client);
            skipUtf8Bom(inputStream);

            AtomicLong count = new AtomicLong();
            var progress = new Progress(collection.getWriteConcern().isAcknowledged());

            Flux<BulkWriteResult> flowable = this.source(runContext, inputStream)
                .onErrorMap(e -> new ReadFailure(e))
                .doOnNext(docWriteRequest ->
                {
                    count.incrementAndGet();
                })
                .buffer(rChunk, rChunk)
                .map(indexRequests ->
                {
                    List<WriteModel<Bson>> bulkOperations = new ArrayList<>(indexRequests);

                    return progress.write(collection, bulkOperations);
                });

            try {
                flowable.blockLast();
            } catch (WriteFailure e) {
                // the failed task keeps the outputs, so they show what was applied before the failure
                metrics(runContext, collection, progress.requests, progress.applied);
                throw new RunnableTaskException(e.getMessage(), e.getCause(), progress.output(progress.applied));
            } catch (ReadFailure e) {
                var original = e.getCause();
                metrics(runContext, collection, progress.requests, progress.applied);
                throw new RunnableTaskException(
                    original.getMessage() + " (" + Progress.count(progress.applied) + " applied before it)",
                    original.getCause(),
                    progress.output(progress.applied)
                );
            } catch (RuntimeException e) {
                metrics(runContext, collection, progress.requests, progress.applied);
                throw e;
            }

            // metrics & finalize
            metrics(runContext, collection, progress.requests, count.get());

            logger.info(
                "Successfully sent {} requests for {} records",
                progress.requests,
                count.get()
            );

            return progress.output(count.get());
        }
    }

    // files saved as "UTF-8 with BOM", as Excel, PowerShell and Notepad do, start with it, and neither reader accepts it
    private static void skipUtf8Bom(InputStream inputStream) throws IOException {
        inputStream.mark(UTF8_BOM.length);
        if (!Arrays.equals(inputStream.readNBytes(UTF8_BOM.length), UTF8_BOM)) {
            inputStream.reset();
        }
    }

    private static void metrics(RunContext runContext, MongoCollection<Bson> collection, long requests, long records) {
        runContext.metric(
            Counter.of(
                "requests.count", requests,
                "database", collection.getNamespace().getDatabaseName(),
                "collection", collection.getNamespace().getCollectionName()
            )
        );
        runContext.metric(
            Counter.of(
                "records", records,
                "database", collection.getNamespace().getDatabaseName(),
                "collection", collection.getNamespace().getCollectionName()
            )
        );
    }

    // records are read ahead of the chunk being written, so only applied tells how far the run got
    static class Progress {
        // the cluster is still being discovered when the run starts, so the server's own limit can't be read reliably
        private static final int MAX_DOCUMENT_SIZE = ServerDescription.getDefaultMaxDocumentSize();

        private long requests;
        private long applied;
        private final boolean acknowledged;
        private int insertedCount;
        private int matchedCount;
        private int modifiedCount;
        private int deletedCount;
        private int upsertedCount;

        Progress(boolean acknowledged) {
            this.acknowledged = acknowledged;
        }

        BulkWriteResult write(MongoCollection<Bson> collection, List<WriteModel<Bson>> chunk) {
            var records = range(this.applied + 1, this.applied + chunk.size());
            this.requests++;

            BulkWriteResult result;
            try {
                result = collection.bulkWrite(chunk);
            } catch (MongoBulkWriteException e) {
                this.add(e.getWriteResult());

                if (e.getWriteErrors().isEmpty()) {
                    this.applied += chunk.size();
                    var writeConcernError = e.getWriteConcernError() != null ? e.getWriteConcernError().getMessage() : e.getMessage();
                    throw new WriteFailure(
                        "MongoDB reported a write concern error for the chunk of " + records + ": its records were applied but may not be durable (" +
                            count(this.applied) + " applied in total): " + writeConcernError,
                        e
                    );
                }

                // the bulkWrite is ordered, so the operations before the failing one are applied and none after it
                var error = e.getWriteErrors().get(0);
                this.applied += error.getIndex();
                throw new WriteFailure("Record " + (this.applied + 1) + " failed (" + count(this.applied) + " applied before it): " + error.getMessage(), e);
            } catch (RuntimeException e) {
                if (isDriverRejection(e)) {
                    var offendingIndex = findOffendingIndex(chunk, collection.getCodecRegistry());
                    if (offendingIndex == null && chunk.size() == 1) {
                        offendingIndex = 0;
                    }

                    if (offendingIndex != null) {
                        var recordNumber = this.applied + 1 + offendingIndex;
                        String appliedInfo;
                        if (e instanceof BsonMaximumSizeExceededException) {
                            if (this.acknowledged) {
                                // exact for inserts; the other types can't be counted without the server's result
                                for (var i = 0; i < offendingIndex; i++) {
                                    if (chunk.get(i) instanceof InsertOneModel) {
                                        this.insertedCount++;
                                    }
                                }
                            }
                            this.applied += offendingIndex;
                            appliedInfo = count(this.applied) + " applied before it";
                        } else if (chunk.size() == 1) {
                            appliedInfo = count(this.applied) + " applied before it";
                        } else {
                            appliedInfo = "it's unknown whether an earlier batch was applied";
                        }

                        throw new WriteFailure(
                            "Record " + recordNumber + " was rejected by the driver (" + appliedInfo + "): " + e.getMessage(),
                            e
                        );
                    }

                    throw new WriteFailure(
                        "The chunk of " + records + " was rejected by the driver (it's unknown whether an earlier batch was applied): " + e.getMessage(),
                        e
                    );
                }

                // no write result, for example after a network error or a failover
                throw new WriteFailure(
                    "The chunk of %s failed and MongoDB returned no result, so it's unknown which of its records were applied (%s applied before it): %s"
                        .formatted(records, count(this.applied), MongoDbService.errorMessage(e)),
                    e
                );
            }

            this.add(result);
            this.applied += chunk.size();
            return result;
        }

        private static boolean isDriverRejection(Throwable e) {
            return e instanceof BsonMaximumSizeExceededException
                || e instanceof CodecConfigurationException
                || e instanceof IllegalArgumentException;
        }

        private Integer findOffendingIndex(List<WriteModel<Bson>> chunk, CodecRegistry registry) {
            var activeRegistry = registry != null ? registry : MongoClientSettings.getDefaultCodecRegistry();
            for (var i = 0; i < chunk.size(); i++) {
                try {
                    validateModel(chunk.get(i), activeRegistry);
                } catch (Exception ex) {
                    return i;
                }
            }
            return null;
        }

        private void validateModel(WriteModel<Bson> model, CodecRegistry registry) {
            if (model instanceof InsertOneModel<Bson> insert) {
                validateBson(insert.getDocument(), registry);
            } else if (model instanceof ReplaceOneModel<Bson> replace) {
                validateBson(replace.getFilter(), registry);
                validateBson(replace.getReplacement(), registry);
            } else if (model instanceof UpdateOneModel<Bson> update) {
                validateUpdate(registry, update.getFilter(), update.getUpdate(), update.getUpdatePipeline());
            } else if (model instanceof UpdateManyModel<Bson> update) {
                validateUpdate(registry, update.getFilter(), update.getUpdate(), update.getUpdatePipeline());
            } else if (model instanceof DeleteOneModel<Bson> delete) {
                validateDelete(registry, delete.getFilter());
            } else if (model instanceof DeleteManyModel<Bson> delete) {
                validateDelete(registry, delete.getFilter());
            }
        }

        private void validateUpdate(CodecRegistry registry, Bson filter, Bson update, List<? extends Bson> updatePipeline) {
            validateBson(filter, registry);
            if (update != null) {
                validateBson(update, registry, new UpdateOperatorFieldNameValidator());
            }
            if (updatePipeline != null) {
                for (var stage : updatePipeline) {
                    validateBson(stage, registry);
                }
            }
        }

        private void validateDelete(CodecRegistry registry, Bson filter) {
            validateBson(filter, registry);
        }

        private void validateBson(Bson bson, CodecRegistry registry) {
            validateBson(bson, registry, null);
        }

        private void validateBson(Bson bson, CodecRegistry registry, FieldNameValidator validator) {
            if (bson == null) {
                return;
            }
            var doc = bson.toBsonDocument(BsonDocument.class, registry);
            var buffer = new BasicOutputBuffer();
            var binaryWriterSettings = new BsonBinaryWriterSettings(MAX_DOCUMENT_SIZE);
            try (
                var writer = validator != null
                    ? new BsonBinaryWriter(new BsonWriterSettings(), binaryWriterSettings, buffer, validator)
                    : new BsonBinaryWriter(new BsonWriterSettings(), binaryWriterSettings, buffer)
            ) {
                new BsonDocumentCodec().encode(writer, doc, EncoderContext.builder().build());
            }
        }

        private void add(BulkWriteResult result) {
            // a w=0 result throws on every getter, so its counts are skipped and the next chunks still run
            if (!result.wasAcknowledged()) {
                return;
            }

            this.insertedCount += result.getInsertedCount();
            this.matchedCount += result.getMatchedCount();
            this.modifiedCount += result.getModifiedCount();
            this.deletedCount += result.getDeletedCount();
            this.upsertedCount += result.getUpserts().size();
        }

        Output output(long size) {
            return Output.builder()
                .size(size)
                .wasAcknowledged(this.acknowledged)
                .matchedCount(this.matchedCount)
                .insertedCount(this.insertedCount)
                .modifiedCount(this.modifiedCount)
                .deletedCount(this.deletedCount)
                .upsertedCount(this.upsertedCount)
                .build();
        }

        // record numbers count from 1 across the whole source file
        private static String range(long first, long last) {
            return first == last ? "record " + first : "records " + first + " to " + last;
        }

        static String count(long records) {
            return records == 1 ? "1 record" : records + " records";
        }
    }

    // public-API equivalent of the driver's internal update validator: top-level names must be operators
    private static class UpdateOperatorFieldNameValidator implements FieldNameValidator {
        @Override
        public boolean validate(String fieldName) {
            return fieldName.startsWith("$");
        }

        @Override
        public String getValidationErrorMessage(String fieldName) {
            return "Invalid BSON field name " + fieldName + ": update documents must only contain update operators such as $set";
        }

        @Override
        public FieldNameValidator getValidatorForField(String fieldName) {
            return new FieldNameValidator() {
                @Override
                public boolean validate(String name) {
                    return true;
                }

                @Override
                public FieldNameValidator getValidatorForField(String name) {
                    return this;
                }
            };
        }
    }

    static class WriteFailure extends RuntimeException {
        WriteFailure(String message, Throwable cause) {
            super(message, cause);
        }
    }

    private static class ReadFailure extends RuntimeException {
        ReadFailure(Throwable cause) {
            super(cause);
        }
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Rows processed",
            description = "Total records read from the source file. When a write fails, the records applied before it."
        )
        private Long size;

        @Schema(
            title = "Whether the writes were acknowledged",
            description = "False with an unacknowledged write concern (`w=0`): the counts are then 0."
        )
        private Boolean wasAcknowledged;

        @Schema(
            title = "Inserted documents",
            description = "Count of documents created by bulk writes. 0 for unacknowledged writes (`w=0`), which have no counts to report."
        )
        @Builder.Default
        private int insertedCount = 0;

        @Schema(
            title = "Matched documents",
            description = "Documents matched by update or replacement models. After a task fails on a driver rejection, this count doesn't include the batch the driver sent just before the rejected record. 0 for unacknowledged writes (`w=0`), which have no counts to report."
        )
        @Builder.Default
        private int matchedCount = 0;

        @Schema(
            title = "Deleted documents",
            description = "Documents removed by bulk delete models. After a task fails on a driver rejection, this count doesn't include the batch the driver sent just before the rejected record. 0 for unacknowledged writes (`w=0`), which have no counts to report."
        )
        @Builder.Default
        private int deletedCount = 0;

        @Schema(
            title = "Modified documents",
            description = "Documents updated by bulk operations. After a task fails on a driver rejection, this count doesn't include the batch the driver sent just before the rejected record. 0 for unacknowledged writes (`w=0`), which have no counts to report."
        )
        @Builder.Default
        private int modifiedCount = 0;

        @Schema(
            title = "Upserted documents",
            description = "Documents created by update or replacement models with `upsert: true` that matched no document. Only `Bulk` sends these models, so it's always 0 for `Load`. After a task fails on a driver rejection, this count doesn't include the batch the driver sent just before the rejected record. 0 for unacknowledged writes (`w=0`), which have no counts to report."
        )
        @Builder.Default
        private int upsertedCount = 0;
    }
}
