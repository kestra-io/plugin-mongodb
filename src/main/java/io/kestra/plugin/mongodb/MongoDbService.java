package io.kestra.plugin.mongodb;

import java.io.IOException;
import java.time.Instant;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import javax.net.ssl.SSLHandshakeException;

import org.apache.commons.lang3.exception.ExceptionUtils;
import org.bson.BsonArray;
import org.bson.BsonBinarySubType;
import org.bson.BsonBoolean;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonObjectId;
import org.bson.BsonString;
import org.bson.BsonType;
import org.bson.BsonValue;
import org.bson.conversions.Bson;
import org.bson.json.JsonReader;
import org.bson.types.Decimal128;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.MongoException;
import com.mongodb.MongoNodeIsRecoveringException;
import com.mongodb.MongoNotPrimaryException;
import com.mongodb.MongoOperationTimeoutException;
import com.mongodb.MongoSocketException;
import com.mongodb.MongoSocketOpenException;
import com.mongodb.MongoSocketReadException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.MongoWriteConcernException;
import com.mongodb.MongoWriteException;
import com.mongodb.client.model.Collation;
import com.mongodb.client.model.CollationAlternate;
import com.mongodb.client.model.CollationCaseFirst;
import com.mongodb.client.model.CollationMaxVariable;
import com.mongodb.client.model.CollationStrength;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.JacksonMapper;

public abstract class MongoDbService {
    /**
     * Maximum levels of nesting MongoDB accepts in a document.
     */
    public static final int MAX_NESTING_DEPTH = 100;

    // what the driver reports when MongoDB closes a connection without replying, for example at its connection limit
    private static final String CLOSED_CONNECTION = "Prematurely reached end of stream";

    // the same during a TLS handshake, also what a MongoDB with TLS disabled causes when it receives one
    private static final String CLOSED_TLS_HANDSHAKE = "Remote host terminated the handshake";

    static final String CLOSED_CONNECTION_HINT = "MongoDB closed the connection without replying. Likely causes: it has reached its connection limit "
        + "(`net.maxIncomingConnections`), it requires TLS and the connection doesn't use it, the connection uses TLS (`tls=true`, `mongodb+srv`, "
        + "`caCertificate` or `clientCertificate`) and MongoDB has TLS disabled, it requires a client certificate and `clientCertificate` is missing "
        + "or not trusted, or it stopped or restarted. Check the MongoDB server log";

    /**
     * How an ObjectId is rendered in task output. HEX keeps the pre-existing bare hex string; EXTENDED_JSON
     * wraps it as {"$oid": "..."}, which Load decodes back to an ObjectId.
     */
    public enum ObjectIdFormat {
        HEX,
        EXTENDED_JSON
    }

    // ofJson() drops null map entries, so {deletedAt: null} becomes {} and matches every document.
    static final ObjectMapper JSON_WITH_NULL_MAP_ENTRIES = JacksonMapper.ofJson().copy()
        .setDefaultPropertyInclusion(JsonInclude.Value.construct(JsonInclude.Include.NON_NULL, JsonInclude.Include.ALWAYS));

    /**
     * Parses a JSON object into a document, failing first when it nests objects or arrays deeper than
     * {@code maxDepth}, so that the parser's recursion stays bounded on hostile input.
     */
    public static BsonDocument parse(String json, int maxDepth) {
        checkNestingDepth(json, maxDepth);
        return BsonDocument.parse(json);
    }

    public static BsonDocument parse(String json) {
        return parse(json, MAX_NESTING_DEPTH);
    }

    // walks the text with the driver's own reader, without recursion, so it counts what BsonDocument.parse will see
    private static void checkNestingDepth(String json, int maxDepth) {
        var reader = new JsonReader(json);
        var isDocument = new boolean[maxDepth + 1];
        var depth = 0;

        try {
            var type = reader.readBsonType();
            while (true) {
                if (type == BsonType.DOCUMENT || type == BsonType.ARRAY || type == BsonType.JAVASCRIPT_WITH_SCOPE) {
                    if (++depth > maxDepth) {
                        throw nestingTooDeep("The JSON value");
                    }
                    isDocument[depth] = type != BsonType.ARRAY;
                    if (type == BsonType.ARRAY) {
                        reader.readStartArray();
                    } else {
                        // skipValue() would recurse through the scope without a limit, so it is walked like a document
                        if (type == BsonType.JAVASCRIPT_WITH_SCOPE) {
                            reader.readJavaScriptWithScope();
                        }
                        reader.readStartDocument();
                    }
                } else {
                    reader.skipValue();
                }

                while (true) {
                    if (depth == 0) {
                        return;
                    }
                    type = reader.readBsonType();
                    if (type != BsonType.END_OF_DOCUMENT) {
                        break;
                    }
                    if (isDocument[depth]) {
                        reader.readEndDocument();
                    } else {
                        reader.readEndArray();
                    }
                    depth--;
                }
                if (isDocument[depth]) {
                    reader.readName();
                }
            }
        } catch (NestingTooDeepException e) {
            throw e;
        } catch (RuntimeException e) {
            // malformed JSON: BsonDocument.parse reports it with its own message, after at most maxDepth levels
        }
    }

    /**
     * Depth of a value, counting the value itself as one level when it is an object or an array. Only call it on
     * values that went through {@link #parse(String, int)}, whose depth is bounded.
     */
    public static int depth(BsonValue value) {
        if (value.isDocument()) {
            return 1 + value.asDocument().values().stream().mapToInt(MongoDbService::depth).max().orElse(0);
        } else if (value.isArray()) {
            return 1 + value.asArray().stream().mapToInt(MongoDbService::depth).max().orElse(0);
        } else if (value.isJavaScriptWithScope()) {
            return depth(value.asJavaScriptWithScope().getScope());
        }
        return 0;
    }

    public static void checkDepth(BsonValue value, String what) {
        if (depth(value) > MAX_NESTING_DEPTH) {
            throw nestingTooDeep(what);
        }
    }

    /**
     * Whether a deserialized value nests deeper than {@link #MAX_NESTING_DEPTH}. It stops descending at the limit,
     * so its recursion is bounded.
     */
    public static boolean exceedsMaxDepth(Object value, int level) {
        if (level > MAX_NESTING_DEPTH && (value instanceof Map || value instanceof List)) {
            return true;
        }
        if (value instanceof Map<?, ?> map) {
            return map.values().stream().anyMatch(v -> exceedsMaxDepth(v, level + 1));
        } else if (value instanceof List<?> list) {
            return list.stream().anyMatch(v -> exceedsMaxDepth(v, level + 1));
        }
        return false;
    }

    public static IllegalArgumentException nestingTooDeep(String what) {
        return new NestingTooDeepException(
            what + " is nested more than " + MAX_NESTING_DEPTH + " levels deep: MongoDB accepts at most " + MAX_NESTING_DEPTH
                + " levels of nesting in a document, flatten the data"
        );
    }

    private static class NestingTooDeepException extends IllegalArgumentException {
        NestingTooDeepException(String message) {
            super(message);
        }
    }

    /**
     * Renders a document property: a map, or a string holding a JSON object, which fails with the property's name
     * when it isn't one.
     *
     * @param property the property's name, such as "filter", used in the error
     */
    @SuppressWarnings("unchecked")
    public static BsonDocument toDocument(RunContext runContext, String property, Object value) throws IllegalVariableEvaluationException, IOException {
        if (value instanceof String) {
            return parseProperty(property, runContext.render((String) value));
        } else if (value instanceof Map) {
            return toDocument(runContext.render((Map<String, Object>) value));
        } else if (value == null) {
            return new BsonDocument();
        } else {
            throw new IllegalVariableEvaluationException("Invalid value type '" + value.getClass() + "'");
        }
    }

    // what Long.parseLong reports for an integer that doesn't fit in 64 bits
    private static final Pattern INTEGER_OUT_OF_RANGE = Pattern.compile("For input string: \"(-?\\d+)\"");

    // no cause: the message already carries the reason, and a cause is logged as a second ERROR line
    static BsonDocument parseProperty(String property, String json) {
        if (json.isBlank()) {
            throw new IllegalArgumentException("`" + property + "` rendered to an empty string, which isn't a JSON object: check the expression it's rendered from");
        }

        try {
            return parse(json);
        } catch (NestingTooDeepException e) {
            throw e;
        } catch (RuntimeException e) {
            var reason = String.valueOf(e.getMessage());
            var hint = invalidJsonHint(json, e);
            if (hint != null) {
                reason = (reason.endsWith(".") ? reason.substring(0, reason.length() - 1) : reason) + ". " + hint;
            }
            throw new IllegalArgumentException("`" + property + "` is not a valid JSON object: " + reason);
        }
    }

    // the driver's reader reports these two mistakes with bare JDK errors that don't say what is wrong
    private static String invalidJsonHint(String json, RuntimeException e) {
        var outOfRange = e instanceof NumberFormatException && e.getMessage() != null ? INTEGER_OUT_OF_RANGE.matcher(e.getMessage()) : null;
        if (outOfRange != null && outOfRange.matches()) {
            return "An integer must fit in 64 bits: write a larger one as {\"$numberDecimal\": \"" + outOfRange.group(1) + "\"} or as a string";
        }

        if (json.indexOf('\\') >= 0) {
            return "In JSON, a backslash starts an escape sequence such as \\n: write \\\\ for a literal backslash, for example in a Windows path";
        }

        return null;
    }

    // for values that are already rendered: rendering them again would evaluate data as Pebble expressions
    public static BsonDocument toDocument(Map<String, Object> rendered) throws IOException {
        if (exceedsMaxDepth(rendered, 1)) {
            throw nestingTooDeep("The document");
        }

        return BsonDocument.parse(JSON_WITH_NULL_MAP_ENTRIES.writeValueAsString(rendered));
    }

    // add the _id before the driver does: with MongoCollection<Bson> it fails when the last field name written is a nested _id
    public static <T extends Map<String, ? super BsonObjectId>> T withId(T document) {
        if (document.get("_id") == null) {
            document.put("_id", new BsonObjectId());
        }

        return document;
    }

    /**
     * Renders a list of documents property: a list of maps, or a string holding a JSON array of objects, which
     * fails with the property's name when it isn't one.
     *
     * @param property the property's name, such as "arrayFilters", used in the error
     */
    @SuppressWarnings("unchecked")
    public static List<Bson> toDocumentList(RunContext runContext, String property, Object value) throws IllegalVariableEvaluationException, IOException {
        if (value instanceof String) {
            var json = runContext.render((String) value);
            if (json.isBlank()) {
                throw new IllegalArgumentException("`" + property + "` rendered to an empty string, which isn't a JSON array: check the expression it's rendered from");
            }

            BsonArray array;
            try {
                checkNestingDepth(json, MAX_NESTING_DEPTH);
                array = BsonArray.parse(json);
            } catch (NestingTooDeepException e) {
                throw e;
            } catch (RuntimeException e) {
                throw new IllegalArgumentException("`" + property + "` is not a valid JSON array of objects: " + e.getMessage());
            }

            var documents = new ArrayList<Bson>();
            for (var element : array) {
                if (!element.isDocument()) {
                    throw new IllegalArgumentException("`" + property + "` must only hold JSON objects, but holds a " + element.getBsonType().name().toLowerCase(Locale.ROOT));
                }
                documents.add(element.asDocument());
            }
            return documents;
        } else if (value instanceof List<?> list) {
            var documents = new ArrayList<Bson>();
            for (var element : list) {
                if (!(element instanceof Map)) {
                    throw new IllegalArgumentException("`" + property + "` must be a list of maps, but holds " + (element == null ? "null" : "a " + element.getClass().getSimpleName()));
                }
                documents.add(toDocument(runContext.render((Map<String, Object>) element)));
            }
            return documents;
        } else if (value == null) {
            return null;
        } else {
            throw new IllegalVariableEvaluationException("Invalid value type '" + value.getClass() + "'");
        }
    }

    /**
     * Renders an index hint property: an index name, or a key pattern as a map or as a string holding a JSON object.
     * Returns null when the property isn't set.
     */
    @SuppressWarnings("unchecked")
    public static BsonValue toHint(RunContext runContext, String property, Object value) throws IllegalVariableEvaluationException, IOException {
        if (value instanceof String) {
            var rendered = runContext.render((String) value).trim();
            if (rendered.isEmpty()) {
                throw new IllegalArgumentException("`" + property + "` rendered to an empty string: set an index name or a key pattern");
            }
            return rendered.startsWith("{") ? parseProperty(property, rendered) : new BsonString(rendered);
        } else if (value instanceof Map) {
            return toDocument(runContext.render((Map<String, Object>) value));
        } else if (value == null) {
            return null;
        } else {
            throw new IllegalVariableEvaluationException("Invalid value type '" + value.getClass() + "'");
        }
    }

    /**
     * Passes a hint to the driver's options: a string as an index name, a document as a key pattern. Does nothing
     * when the hint is null.
     */
    static void applyHint(BsonValue value, Consumer<String> hintString, Consumer<Bson> hint) {
        if (value == null) {
            return;
        }

        if (value.isString()) {
            hintString.accept(value.asString().getValue());
        } else if (value.isDocument()) {
            hint.accept(value.asDocument());
        } else {
            throw new IllegalArgumentException("hint must be an index name or a key pattern document");
        }
    }

    private static final Map<String, BsonType> COLLATION_FIELDS = new LinkedHashMap<>();

    static {
        COLLATION_FIELDS.put("locale", BsonType.STRING);
        COLLATION_FIELDS.put("caseLevel", BsonType.BOOLEAN);
        COLLATION_FIELDS.put("caseFirst", BsonType.STRING);
        COLLATION_FIELDS.put("strength", BsonType.INT32);
        COLLATION_FIELDS.put("numericOrdering", BsonType.BOOLEAN);
        COLLATION_FIELDS.put("alternate", BsonType.STRING);
        COLLATION_FIELDS.put("maxVariable", BsonType.STRING);
        COLLATION_FIELDS.put("normalization", BsonType.BOOLEAN);
        COLLATION_FIELDS.put("backwards", BsonType.BOOLEAN);
    }

    private static final Pattern INT32 = Pattern.compile("-?\\d{1,9}");

    /**
     * Renders a collation property, a map or a string holding a JSON object, and reads it strictly: an unknown
     * field or a value of the wrong type fails with the property and field names. A string holding an integer or a
     * boolean is accepted for the fields of that type, because a templated map value always renders to a string.
     * Returns null when the property isn't set.
     */
    public static Collation toCollation(RunContext runContext, String property, Object value) throws IllegalVariableEvaluationException, IOException {
        if (value == null) {
            return null;
        }

        var document = toDocument(runContext, property, value);
        var unknown = document.keySet().stream().filter(key -> !COLLATION_FIELDS.containsKey(key)).toList();
        if (!unknown.isEmpty()) {
            throw new IllegalArgumentException(
                "`" + property + "` has unknown field" + (unknown.size() > 1 ? "s " : " ") + String.join(", ", unknown)
                    + ": the supported fields are " + String.join(", ", COLLATION_FIELDS.keySet())
            );
        }

        var checked = new BsonDocument();
        for (var entry : document.entrySet()) {
            var field = property + "." + entry.getKey();
            var fieldValue = coerce(field, COLLATION_FIELDS.get(entry.getKey()), entry.getValue());
            try {
                collation(new BsonDocument(entry.getKey(), fieldValue));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("`" + field + "` is invalid: " + e.getMessage());
            }
            checked.put(entry.getKey(), fieldValue);
        }

        return collation(checked);
    }

    private static BsonValue coerce(String field, BsonType expected, BsonValue value) {
        if (value.getBsonType() == expected) {
            return value;
        }

        if (value.isString()) {
            var text = value.asString().getValue().trim();
            if (expected == BsonType.INT32 && INT32.matcher(text).matches()) {
                return new BsonInt32(Integer.parseInt(text));
            }
            if (expected == BsonType.BOOLEAN && (text.equals("true") || text.equals("false"))) {
                return BsonBoolean.valueOf(Boolean.parseBoolean(text));
            }
        }

        var wanted = switch (expected) {
            case INT32 -> "an integer";
            case BOOLEAN -> "true or false";
            default -> "a string";
        };
        throw new IllegalArgumentException("`" + field + "` must be " + wanted + ", but is " + toRelaxedJson(value));
    }

    /**
     * Reads a collation document, such as {"locale": "en", "strength": 2}. Unknown fields are ignored, as in
     * {@code Bulk}; tasks with a collation property use {@link #toCollation} instead.
     */
    static Collation collation(BsonDocument document) {
        Collation.Builder builder = Collation.builder();

        Map<String, Consumer<BsonValue>> collationOptions = Map.of(
            "locale", value -> builder.locale(value.asString().getValue()),
            "caseLevel", value -> builder.caseLevel(value.asBoolean().getValue()),
            "caseFirst", value -> builder.collationCaseFirst(CollationCaseFirst.fromString(value.asString().getValue())),
            "strength", value -> builder.collationStrength(CollationStrength.fromInt(value.asInt32().getValue())),
            "numericOrdering", value -> builder.numericOrdering(value.asBoolean().getValue()),
            "alternate", value -> builder.collationAlternate(CollationAlternate.fromString(value.asString().getValue())),
            "maxVariable", value -> builder.collationMaxVariable(CollationMaxVariable.fromString(value.asString().getValue())),
            "normalization", value -> builder.normalization(value.asBoolean().getValue()),
            "backwards", value -> builder.backwards(value.asBoolean().getValue())
        );

        document.forEach((key, value) ->
        {
            if (collationOptions.containsKey(key)) {
                collationOptions.get(key).accept(value);
            }
        });

        return builder.build();
    }

    static List<Map<String, Object>> readMapList(String json) throws IOException {
        return JSON_WITH_NULL_MAP_ENTRIES.readValue(json, new TypeReference<>() {
        });
    }

    // the write was applied on the primary but the requested write concern was not met; this is not always a
    // timeout, e.g. "Not enough data-bearing nodes" on a single-member replica set, so the wording stays neutral
    static String writeConcernErrorMessage(MongoWriteConcernException e) {
        return "MongoDB reported a write concern error; the write was applied on the primary but may not be durable: " + e.getMessage();
    }

    /**
     * Says why the outcome of a failed write is unknown, or returns null when the error is definite.
     * A failover or a network error during the write ends it without an answer, and a multi-document write
     * stopping at a failing document keeps the documents written before it; errors raised before the write was
     * sent wrote nothing.
     *
     * @param many whether the write touches several documents, so that it can stop part way
     */
    static String unknownWriteOutcome(MongoException e, boolean many) {
        // the driver labels a failure where it knows nothing was sent, such as after a failed retry
        if (e.hasErrorLabel("NoWritesPerformed") || e instanceof MongoSocketOpenException) {
            return null;
        }

        if (
            e instanceof MongoSocketException
                || e instanceof MongoOperationTimeoutException
                || e instanceof MongoNotPrimaryException
                || e instanceof MongoNodeIsRecoveringException
        ) {
            // other MongoTimeoutExceptions come from server selection or the connection pool, before the write is sent
            return "before MongoDB confirmed it";
        }

        // a single-document write is atomic, so its write errors are definite
        if (many && e instanceof MongoWriteException) {
            return "when MongoDB stopped at a failing document";
        }

        return null;
    }

    /**
     * The error for a write whose outcome is unknown, keeping the driver error as its cause.
     *
     * @param operation the write that failed: an operation such as UPDATE_MANY, or a name such as "insert"
     * @param unknown what is unknown, e.g. "it's unknown whether the document was updated"
     * @param retry what the user should know before retrying
     */
    static IllegalStateException unknownWriteOutcomeError(Object operation, String cause, String unknown, String retry, MongoException e) {
        return new IllegalStateException("The %s failed %s, so %s. %s: %s".formatted(operation, cause, unknown, retry, errorMessage(e)), e);
    }

    /**
     * Whether MongoDB closed the connection without replying: either the operation's own connection, or the
     * monitoring connection, which a server selection timeout only reports in the cluster view of its message.
     */
    static boolean isClosedConnection(Throwable e) {
        return ExceptionUtils.getThrowableList(e).stream().anyMatch(cause ->
        {
            var message = cause.getMessage();
            if (message == null) {
                return false;
            }

            if (cause instanceof MongoTimeoutException) {
                return message.contains(CLOSED_CONNECTION) || message.contains(CLOSED_TLS_HANDSHAKE);
            }

            return cause instanceof MongoSocketReadException && message.contains(CLOSED_CONNECTION)
                || cause instanceof SSLHandshakeException && message.contains(CLOSED_TLS_HANDSHAKE);
        });
    }

    static String errorMessage(Throwable e) {
        return isClosedConnection(e) ? "%s: %s".formatted(CLOSED_CONNECTION_HINT, e.getMessage()) : e.getMessage();
    }

    static MongoException withClosedConnectionHint(MongoException e) {
        return isClosedConnection(e) ? new MongoException(errorMessage(e), e) : e;
    }

    public static String toIdString(BsonValue id) {
        switch (id.getBsonType()) {
            case OBJECT_ID:
                return id.asObjectId().getValue().toString();
            case STRING:
                return id.asString().getValue();
            case INT32:
                return String.valueOf(id.asInt32().getValue());
            case INT64:
                return String.valueOf(id.asInt64().getValue());
            case DOUBLE:
                return String.valueOf(id.asDouble().getValue());
            case DECIMAL128:
                return id.asDecimal128().getValue().toString();
            case BINARY: {
                var binary = id.asBinary();
                // legacy subtype 3 UUIDs use a different byte order in each driver, so only subtype 4 is decoded
                if (binary.getType() == BsonBinarySubType.UUID_STANDARD.getValue() && binary.getData().length == 16) {
                    return binary.asUuid().toString();
                }
                return toRelaxedJson(id);
            }
            default:
                return toRelaxedJson(id);
        }
    }

    // a stable form for any other type, e.g. {"a": 1} or {"$date": "2024-01-01T00:00:00Z"}
    private static String toRelaxedJson(BsonValue value) {
        // only a document serializes on its own, so the value is written as a field and the field's JSON is kept
        var json = new BsonDocument("v", value).toJson();
        return json.substring(json.indexOf(':') + 1, json.length() - 1).strip();
    }

    public static Object map(BsonValue doc, ObjectIdFormat objectIdFormat) {
        switch (doc.getBsonType()) {
            case NULL:
                return null;

            case INT32:
                return doc.asInt32().getValue();
            case INT64:
                return doc.asInt64().getValue();
            case DOUBLE:
                return doc.asDouble().getValue();
            case DECIMAL128:
                return decimal(doc.asDecimal128().getValue());

            case STRING:
                return doc.asString().getValue();

            case BOOLEAN:
                return doc.asBoolean().getValue();

            case DATE_TIME:
                return Instant.ofEpochMilli(doc.asDateTime().getValue());

            case DOCUMENT:
                return doc
                    .asDocument()
                    .entrySet()
                    .stream()
                    .map(
                        e -> new AbstractMap.SimpleEntry<>(
                            e.getKey(),
                            map(e.getValue(), objectIdFormat)
                        )
                    )
                    // https://bugs.openjdk.java.net/browse/JDK-8148463
                    .collect(LinkedHashMap::new, (m, v) -> m.put(v.getKey(), v.getValue()), LinkedHashMap::putAll);
            case ARRAY:
                return doc.asArray()
                    .stream()
                    .map(value -> map(value, objectIdFormat))
                    .collect(Collectors.toList());

            // deprecated types, read the way drivers usually decode them
            case SYMBOL:
                return doc.asSymbol().getSymbol();
            case UNDEFINED:
                return null;

            // no JSON equivalent: MongoDB Extended JSON, which Load writes back as the same BSON type
            case OBJECT_ID:
                // Load decodes $oid back to an ObjectId, a bare hex string loads as a String
                return objectIdFormat == ObjectIdFormat.EXTENDED_JSON
                    ? document("$oid", doc.asObjectId().getValue().toHexString())
                    : doc.asObjectId().getValue().toHexString();
            case BINARY: {
                var binary = doc.asBinary();
                if (binary.getType() == BsonBinarySubType.BINARY.getValue()) {
                    return binary.getData();
                }
                if (binary.getType() == BsonBinarySubType.UUID_STANDARD.getValue() && binary.getData().length == 16) {
                    return document("$uuid", binary.asUuid().toString());
                }
                return document(
                    "$binary",
                    document(
                        "base64", Base64.getEncoder().encodeToString(binary.getData()),
                        "subType", "%02x".formatted(binary.getType() & 0xFF)
                    )
                );
            }
            case TIMESTAMP:
                // seconds and increment are unsigned 32-bit values
                return document(
                    "$timestamp",
                    document(
                        "t", Integer.toUnsignedLong(doc.asTimestamp().getTime()),
                        "i", Integer.toUnsignedLong(doc.asTimestamp().getInc())
                    )
                );
            case REGULAR_EXPRESSION:
                return document(
                    "$regularExpression",
                    document("pattern", doc.asRegularExpression().getPattern(), "options", doc.asRegularExpression().getOptions())
                );
            case MIN_KEY:
                return document("$minKey", 1);
            case MAX_KEY:
                return document("$maxKey", 1);
            case JAVASCRIPT:
                return document("$code", doc.asJavaScript().getCode());
            case JAVASCRIPT_WITH_SCOPE:
                return document("$code", doc.asJavaScriptWithScope().getCode(), "$scope", map(doc.asJavaScriptWithScope().getScope(), objectIdFormat));
            case DB_POINTER:
                return document(
                    "$dbPointer",
                    document("$ref", doc.asDBPointer().getNamespace(), "$id", document("$oid", doc.asDBPointer().getId().toHexString()))
                );

            case END_OF_DOCUMENT:
            default:
                throw new IllegalArgumentException("Unsupported BsonValue " + doc.getBsonType() + ":" + doc);
        }
    }

    private static Object decimal(Decimal128 value) {
        try {
            // exact, where a Double keeps about 16 significant digits
            return value.bigDecimalValue();
        } catch (ArithmeticException e) {
            // NaN, infinities and negative zero have no BigDecimal form
            return value.doubleValue();
        }
    }

    // ordered, since Extended JSON readers such as Load recognize a wrapper by its first key
    private static Map<String, Object> document(String key, Object value) {
        var document = new LinkedHashMap<String, Object>();
        document.put(key, value);
        return document;
    }

    private static Map<String, Object> document(String key1, Object value1, String key2, Object value2) {
        var document = document(key1, value1);
        document.put(key2, value2);
        return document;
    }
}
