package io.kestra.plugin.mongodb;

import java.util.Map;

import org.junit.jupiter.api.Test;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

class AggregateWritesToCollectionTest {
    @Test
    void detectsTrailingOutAndMerge() {
        assertThat(Aggregate.writesToCollection(Map.of("$out", "target")), is(true));
        assertThat(Aggregate.writesToCollection(Map.of("$merge", Map.of("into", "target"))), is(true));
    }

    @Test
    void ignoresOtherStages() {
        assertThat(Aggregate.writesToCollection(null), is(false));
        assertThat(Aggregate.writesToCollection(Map.of("$match", Map.of("a", 1))), is(false));
        assertThat(Aggregate.writesToCollection(Map.of("$group", Map.of("_id", "$out"))), is(false));
    }
}
