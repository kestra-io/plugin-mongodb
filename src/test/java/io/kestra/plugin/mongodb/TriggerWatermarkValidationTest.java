package io.kestra.plugin.mongodb;

import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.Map;

import org.bson.BsonArray;
import org.bson.BsonDateTime;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.conditions.ConditionContext;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

// No container: checks TriggerWatermark's per-document validation and projection checks without reaching MongoDB
@KestraTest
class TriggerWatermarkValidationTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void arrayWatermarkInAnEarlierDocumentFailsImmediately() throws Exception {
        var watermark = loadWatermark("u");
        watermark.document(new BsonDocument("_id", new BsonInt32(1)).append("u", new BsonDateTime(at(1).getTime())));

        var withArray = new BsonDocument("_id", new BsonInt32(2))
            .append("u", new BsonArray(List.of(new BsonDateTime(at(0).getTime()), new BsonDateTime(at(5).getTime()))));

        var error = assertThrows(IllegalStateException.class, () -> watermark.document(withArray));
        assertThat(error.getMessage(), containsString("must hold a single value"));
        assertThat(error.getMessage(), containsString("ARRAY"));
    }

    @Test
    void documentWatermarkInAnEarlierDocumentFailsImmediately() throws Exception {
        var watermark = loadWatermark("u");
        var withSubdocument = new BsonDocument("_id", new BsonInt32(1))
            .append("u", new BsonDocument("nested", new BsonInt32(1)));

        var error = assertThrows(IllegalStateException.class, () -> watermark.document(withSubdocument));
        assertThat(error.getMessage(), containsString("must hold a single value"));
        assertThat(error.getMessage(), containsString("DOCUMENT"));
    }

    @Test
    void arrayAlongDottedWatermarkPathFailsImmediately() throws Exception {
        var watermark = loadWatermark("meta.updatedAt");
        var withArrayParent = new BsonDocument("_id", new BsonInt32(1))
            .append("meta", new BsonArray(List.of(new BsonDocument("updatedAt", new BsonDateTime(at(1).getTime())))));

        var error = assertThrows(IllegalStateException.class, () -> watermark.document(withArrayParent));
        assertThat(error.getMessage(), containsString("must hold a single value"));
        assertThat(error.getMessage(), containsString("ARRAY"));
    }

    @Test
    void projectionTransformingWatermarkFieldIsRejected() {
        var trigger = baseTrigger("u")
            .projection(
                Map.of(
                    "title", 1,
                    "u", Map.of("$dateToString", Map.of("format", "%Y-%m-%d %H:%M", "date", "$u"))
                )
            )
            .build();

        var error = assertThrows(IllegalArgumentException.class, () -> evaluate(trigger));
        assertThat(error.getMessage(), containsString("projection"));
        assertThat(error.getMessage(), containsString("u"));
    }

    @Test
    void projectionExcludingWatermarkFieldIsRejected() {
        var trigger = baseTrigger("u")
            .projection(Map.of("u", 0))
            .build();

        var error = assertThrows(IllegalArgumentException.class, () -> evaluate(trigger));
        assertThat(error.getMessage(), containsString("projection"));
        assertThat(error.getMessage(), containsString("u"));
    }

    @Test
    void nestedProjectionTransformingDottedWatermarkFieldIsRejected() {
        var trigger = baseTrigger("meta.updatedAt")
            .projection(Map.of("meta", Map.of("updatedAt", Map.of("$toString", "$meta.updatedAt"))))
            .build();

        var error = assertThrows(IllegalArgumentException.class, () -> evaluate(trigger));
        assertThat(error.getMessage(), containsString("projection"));
        assertThat(error.getMessage(), containsString("meta.updatedAt"));
    }

    @Test
    void inclusionProjectionForWatermarkFieldIsAccepted() throws Exception {
        var hook = loadWatermark("meta.updatedAt");
        assertDoesNotThrow(() -> hook.projection(BsonDocument.parse("{\"title\": 1, \"meta.updatedAt\": 1}")));
        assertDoesNotThrow(() -> hook.projection(BsonDocument.parse("{\"title\": true, \"meta\": true}")));
        assertDoesNotThrow(() -> hook.projection(BsonDocument.parse("{\"meta\": {\"updatedAt\": 1}}")));
        assertDoesNotThrow(() -> hook.projection(BsonDocument.parse("{\"secret\": 0}")));
    }

    private TriggerWatermark loadWatermark(String field) throws Exception {
        var trigger = baseTrigger(field).build();
        var context = TestsUtils.mockTrigger(runContextFactory, trigger);
        return TriggerWatermark.load(
            context.getKey().getRunContext(),
            context.getValue().getNamespace(),
            context.getValue().getFlowId(),
            trigger.getId(),
            field
        );
    }

    private Trigger.TriggerBuilder<?, ?> baseTrigger(String watermarkField) {
        return Trigger.builder()
            .id("watch_" + IdUtils.create())
            .type(Trigger.class.getName())
            .connection(MongoDbConnection.builder().uri(Property.ofValue("mongodb://127.0.0.1:27017")).build())
            .database(Property.ofValue("test"))
            .collection(Property.ofValue("docs"))
            .watermarkField(Property.ofValue(watermarkField));
    }

    private void evaluate(Trigger trigger) throws Exception {
        Map.Entry<ConditionContext, io.kestra.core.models.triggers.Trigger> context = TestsUtils.mockTrigger(runContextFactory, trigger);
        trigger.evaluate(context.getKey(), context.getValue());
    }

    private static Date at(int minute) {
        return Date.from(Instant.parse("2026-01-01T00:00:00Z").plusSeconds(60L * minute));
    }
}
