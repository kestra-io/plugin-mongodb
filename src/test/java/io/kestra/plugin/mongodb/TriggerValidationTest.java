package io.kestra.plugin.mongodb;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.validations.ModelValidator;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;

/**
 * No container: Kestra runs these checks when the flow is saved, so a trigger missing one of these properties is
 * rejected there instead of failing on every poll.
 */
@KestraTest
class TriggerValidationTest {
    @Inject
    private ModelValidator modelValidator;

    private static Trigger.TriggerBuilder<?, ?> trigger() {
        return Trigger.builder()
            .id("watch")
            .type(Trigger.class.getName())
            .connection(
                MongoDbConnection.builder()
                    .uri(Property.ofValue("mongodb://localhost:27017"))
                    .build()
            )
            .database(Property.ofValue("test"))
            .collection(Property.ofValue("docs"));
    }

    @Test
    void triggerWithConnectionDatabaseAndCollectionIsValid() {
        assertThat(modelValidator.isValid(trigger().build()).isPresent(), is(false));
    }

    @Test
    void triggerWithoutConnectionIsRejected() {
        var violation = modelValidator.isValid(trigger().connection(null).build());

        assertThat(violation.isPresent(), is(true));
        assertThat(violation.get().getMessage(), containsString("connection: must not be null"));
    }

    @Test
    void triggerWithoutDatabaseIsRejected() {
        var violation = modelValidator.isValid(trigger().database(null).build());

        assertThat(violation.isPresent(), is(true));
        assertThat(violation.get().getMessage(), containsString("database: must not be null"));
    }

    @Test
    void triggerWithoutCollectionIsRejected() {
        var violation = modelValidator.isValid(trigger().collection(null).build());

        assertThat(violation.isPresent(), is(true));
        assertThat(violation.get().getMessage(), containsString("collection: must not be null"));
    }
}
