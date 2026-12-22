package io.kestra.plugin.mongodb;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.MatchResult;
import java.util.regex.Pattern;

import org.bson.BsonDocument;
import org.bson.BsonObjectId;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;

import com.amazon.ion.system.IonSystemBuilder;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.MappingIterator;
import com.mongodb.client.model.InsertOneModel;
import com.mongodb.client.model.WriteModel;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.FileSerde;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.core.serializers.ion.IonFactory;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;
import lombok.experimental.SuperBuilder;
import reactor.core.publisher.Flux;

import static io.kestra.core.utils.Rethrow.throwFunction;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Bulk insert documents from internal storage",
    description = """
        Reads a Kestra internal storage file of JSON/BSON records and inserts them with MongoDB bulkWrite.
        Each record must be a JSON object, one per line: a record that isn't, such as a JSON array holding the documents, fails the task with its record number.
        A UTF-8 byte order mark at the start of the file is skipped.
        Inherits chunking (default 1000).
        Optionally derives _id from a field and removes that field.
        Objects whose first key is a MongoDB Extended JSON type wrapper (such as `$date`, `$oid` or `$numberDecimal`) are decoded to that BSON type; a malformed wrapper fails the task with the record and field it was found in.
        Offset-aware and zoned date-times are stored as BSON dates representing the same UTC instant, without retaining the original offset or timezone.
        BigInteger values are stored as Decimal128 when exactly representable; otherwise, the task fails with the record number and field path.
        When a write fails, the task fails with the number of the failing record, and its outputs count the records applied before it, which stay in the collection.
        A retry reads the whole file again: records with an `_id`, whether carried by the record or derived via `idKey`, fail on retry with a duplicate key error and are not inserted twice; records without an `_id` receive a generated ObjectId and are inserted again.
        """
)
@Plugin(
    examples = {
        @Example(
            full = true,
            code = """
                id: mongodb_load
                namespace: company.team

                inputs:
                  - id: file
                    type: FILE

                tasks:
                  - id: load
                    type: io.kestra.plugin.mongodb.Load
                    connection:
                      uri: "mongodb://root:example@localhost:27017/?authSource=admin"
                    database: "my_database"
                    collection: "my_collection"
                    from: "{{ inputs.file }}"
                """
        )
    },
    metrics = {
        @Metric(
            name = "records",
            type = Counter.TYPE,
            unit = "count",
            description = "Number of documents processed in the bulk operation; when a write fails, those applied before it"
        ),
        @Metric(
            name = "requests.count",
            type = Counter.TYPE,
            unit = "count",
            description = "Number of bulk requests sent to MongoDB"
        )
    }
)
public class Load extends AbstractLoad {
    // Decimal128's largest finite integer is its maximum 34-digit coefficient scaled by exponent 6111.
    private static final BigInteger DECIMAL128_MAX_INTEGER =
        BigInteger.TEN.pow(34).subtract(BigInteger.ONE).multiply(BigInteger.TEN.pow(6111));

    // Jackson's defaults (1,000 nesting levels, 1,000 bytes per number) fail before the checks below can name the record
    // and field: Decimal128's largest integer takes 2,552 bytes. Both stay bounded to protect against oversized input.
    private static final IonFactory ION_FACTORY = ionFactory(20_000, 10_000);

    private static final Pattern PATH_SEGMENT = Pattern.compile("[^.\\[]+|\\[\\d+]");
    private static final int KEPT_PATH_SEGMENTS = 3;

    @Schema(
        title = "Field used as _id",
        description = """
            If set, the value of this field is stored as `_id` (converted to an `ObjectId` if a 24-character hex string or an `$oid` wrapper, or stored directly as a custom primary key). If the field is missing or null, the record keeps its existing `_id` or receives a generated `ObjectId` if it has none."""
    )
    @PluginProperty(group = "connection")
    private Property<String> idKey;

    @Schema(
        title = "Remove idKey field",
        description = "When true (default), drops the source field after copying it to _id. Has no effect when `idKey` is `_id`."
    )
    @Builder.Default
    @PluginProperty(group = "connection")
    private Property<Boolean> removeIdKey = Property.ofValue(true);

    // first keys that the driver's JsonReader (5.12.0) decodes as a BSON type wrapper; any other object stays a document
    private static final Set<String> EXTENDED_JSON_WRAPPER_KEYS = Set.of(
        "$binary", "$code", "$date", "$dbPointer", "$maxKey", "$minKey", "$numberDecimal", "$numberDouble", "$numberInt",
        "$numberLong", "$oid", "$options", "$regex", "$regularExpression", "$symbol", "$timestamp", "$type", "$undefined", "$uuid"
    );

    @SuppressWarnings("unchecked")
    @Override
    protected Flux<WriteModel<Bson>> source(RunContext runContext, InputStream inputStream) throws Exception {
        var recordNumber = new AtomicLong();
        var rIdKey = runContext.render(this.idKey).as(String.class);
        var rRemoveIdKey = runContext.render(this.removeIdKey).as(Boolean.class).orElse(true);
        var missingIdCount = new AtomicLong();

        var reader = new BufferedReader(new InputStreamReader(inputStream, StandardCharsets.UTF_8), FileSerde.BUFFER_SIZE);

        // core's Ion mapper can't be copied to change its limits, so its reader gets another factory
        var ionReader = JacksonMapper.ofIon().reader().with(ION_FACTORY).forType(Object.class);
        // readValues(Reader) would unwrap a root array into records: passing the parser keeps the array as one record
        MappingIterator<Object> records = ionReader.readValues(ionReader.createParser(reader));

        return FileSerde.readAll(records)
            .<WriteModel<Bson>>map(throwFunction(o ->
            {
                var record = recordNumber.incrementAndGet();
                if (!(o instanceof Map)) {
                    throw new IllegalArgumentException(
                        "Record " + record + " is " + describe(o) + ", not an object: Load expects one JSON object per line"
                            + (o instanceof List ? ", so put each object of the array on its own line" : "")
                    );
                }
                var values = (Map<String, Object>) o;

                // decoded first so that an idKey given as an $oid wrapper is already an ObjectId
                decodeExtendedJsonFields(values, record, "", 1);

                if (rIdKey.isPresent()) {
                    var idKey = rIdKey.get();
                    var id = values.get(idKey);

                    if (id != null) {
                        var idValue = id instanceof String str && ObjectId.isValid(str) ? new BsonObjectId(new ObjectId(str)) : id;
                        values.put("_id", idValue);
                    } else if (values.get("_id") == null) {
                        missingIdCount.incrementAndGet();
                    }

                    // with idKey _id, the source field is the _id just set, so it is kept
                    if (!idKey.equals("_id") && rRemoveIdKey) {
                        values.remove(idKey);
                    }
                }

                // ordinary maps and values go straight into a Document, only Extended JSON wrappers were decoded above
                return new InsertOneModel<Bson>(new Document(MongoDbService.withId(values)));
            }))
            .doOnComplete(() -> {
                if (missingIdCount.get() > 0 && rIdKey.isPresent()) {
                    runContext.logger().warn(
                        "Found {} record(s) with missing or null '{}', generated an ObjectId for each.",
                        missingIdCount.get(),
                        rIdKey.get()
                    );
                }
            });
    }

    private static IonFactory ionFactory(int maxNestingDepth, int maxNumberLength) {
        var factory = new IonFactory(IonSystemBuilder.standard().build());
        factory.setStreamReadConstraints(
            StreamReadConstraints.builder()
                .maxNestingDepth(maxNestingDepth)
                .maxNumberLength(maxNumberLength)
                .build()
        );
        return factory;
    }

    private static String describe(Object value) {
        if (value instanceof List) {
            return "an array";
        } else if (value instanceof Number) {
            return "a number";
        } else if (value instanceof String) {
            return "a string";
        } else if (value instanceof Boolean) {
            return "a boolean";
        }
        return "a value of type " + value.getClass().getSimpleName();
    }

    private static void decodeExtendedJsonFields(Map<String, Object> document, long record, String path, int depth) throws JsonProcessingException {
        for (var entry : document.entrySet()) {
            entry.setValue(decodeExtendedJson(entry.getValue(), record, path.isEmpty() ? entry.getKey() : path + "." + entry.getKey(), depth + 1));
        }
    }

    @SuppressWarnings("unchecked")
    private static Object decodeExtendedJson(Object value, long record, String path, int depth) throws JsonProcessingException {
        if (value instanceof OffsetDateTime offsetDateTime) {
            return offsetDateTime.toInstant();
        } else if (value instanceof ZonedDateTime zonedDateTime) {
            return zonedDateTime.toInstant();
        } else if (value instanceof BigInteger bigInteger) {
            return decodeBigInteger(bigInteger, record, path);
        } else if (value instanceof Map<?, ?> map) {
            // the driver's JsonReader only interprets an object as Extended JSON based on its first key
            String firstKey = map.isEmpty() ? null : map.keySet().iterator().next().toString();
            if (firstKey != null && EXTENDED_JSON_WRAPPER_KEYS.contains(firstKey)) {
                // a wrapper that decodes to a value is a leaf, so it only counts as a level when it stays a document
                if (MongoDbService.exceedsMaxDepth(map, 1)) {
                    throw nestingTooDeep(record, path);
                }
                BsonValue decoded;
                try {
                    // nulls are kept: dropping them would turn {"$date": null} into {} and hide a null next to a wrapper
                    decoded = BsonDocument.parse(MongoDbService.JSON_WITH_NULL_MAP_ENTRIES.writeValueAsString(Map.of("value", map))).get("value");
                } catch (RuntimeException e) {
                    throw new IllegalArgumentException(
                        "Record " + record + ", field '" + path + "': value looks like an Extended JSON " + firstKey + " wrapper but could not be decoded: " + e.getMessage(),
                        e
                    );
                }
                if (!decoded.isDocument()) {
                    return decoded;
                }
            }
            checkDepth(depth, record, path);
            decodeExtendedJsonFields((Map<String, Object>) map, record, path, depth);
        } else if (value instanceof List<?> list) {
            checkDepth(depth, record, path);
            var iterator = ((List<Object>) list).listIterator();
            while (iterator.hasNext()) {
                int index = iterator.nextIndex();
                iterator.set(decodeExtendedJson(iterator.next(), record, path + "[" + index + "]", depth + 1));
            }
        }
        return value;
    }

    private static void checkDepth(int depth, long record, String path) {
        if (depth > MongoDbService.MAX_NESTING_DEPTH) {
            throw nestingTooDeep(record, path);
        }
    }

    private static IllegalArgumentException nestingTooDeep(long record, String path) {
        return MongoDbService.nestingTooDeep("Record " + record + ", field '" + abbreviatePath(path) + "'");
    }

    // keeps the first and last segments of a long field path, so that the error stays readable at the depth limit
    static String abbreviatePath(String path) {
        var segments = PATH_SEGMENT.matcher(path).results().map(MatchResult::group).toList();
        if (segments.size() <= 2 * KEPT_PATH_SEGMENTS + 2) {
            return path;
        }

        return joinPath(segments.subList(0, KEPT_PATH_SEGMENTS)) + " … " + joinPath(segments.subList(segments.size() - KEPT_PATH_SEGMENTS, segments.size()));
    }

    private static String joinPath(List<String> segments) {
        var joined = new StringBuilder();
        for (var segment : segments) {
            if (!joined.isEmpty() && !segment.startsWith("[")) {
                joined.append('.');
            }
            joined.append(segment);
        }
        return joined.toString();
    }

    private static Decimal128 decodeBigInteger(BigInteger value, long record, String path) {
        if (value.abs().compareTo(DECIMAL128_MAX_INTEGER) > 0) {
            throw bigIntegerConversionError(record, path, "value exceeds Decimal128's maximum finite integer magnitude");
        }

        try {
            return new Decimal128(new BigDecimal(value));
        } catch (NumberFormatException e) {
            throw bigIntegerConversionError(record, path, "MongoDB's Decimal128 driver rejected the exact representation", e);
        }
    }

    private static IllegalArgumentException bigIntegerConversionError(long record, String path, String reason) {
        return bigIntegerConversionError(record, path, reason, null);
    }

    private static IllegalArgumentException bigIntegerConversionError(long record, String path, String reason, NumberFormatException cause) {
        return new IllegalArgumentException(
            "Record " + record + ", field '" + path + "': BigInteger cannot be represented exactly as Decimal128: " + reason +
                "; store it as a string to keep every digit",
            cause
        );
    }
}
