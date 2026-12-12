package io.kestra.plugin.mongodb;

import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * No container: a string-form document is parsed before any MongoDB call, so an invalid one fails the task with the
 * name of the property, without reaching the server.
 */
@KestraTest
class DocumentPropertyErrorTest {
    private static final String BACKSLASH_HINT =
        ". In JSON, a backslash starts an escape sequence such as \\n: write \\\\ for a literal backslash, for example in a Windows path";

    @Inject
    private RunContextFactory runContextFactory;

    private static MongoDbConnection connection() {
        return MongoDbConnection.builder().uri(Property.ofValue("mongodb://127.0.0.1:27017")).build();
    }

    private InsertOne insert(String document) {
        return InsertOne.builder()
            .id(IdUtils.create())
            .type(InsertOne.class.getName())
            .connection(connection())
            .database(Property.ofValue("test"))
            .collection(Property.ofValue("docs"))
            .document(document)
            .build();
    }

    private Find find(Object filter, Object projection, Object sort) {
        return Find.builder()
            .id(IdUtils.create())
            .type(Find.class.getName())
            .connection(connection())
            .database(Property.ofValue("test"))
            .collection(Property.ofValue("docs"))
            .filter(filter)
            .projection(projection)
            .sort(sort)
            .build();
    }

    @Test
    void windowsPathNamesThePropertyAndExplainsTheBackslash() {
        // a backslash then "u" starts a unicode escape, so the reader fails on "sers"
        var e = assertThrows(IllegalArgumentException.class, () -> insert("{\"path\": \"C:\\users\\x\"}").run(runContextFactory.of()));

        assertThat(e.getMessage(), startsWith("`document` is not a valid JSON object: "));
        assertThat(e.getMessage(), endsWith(BACKSLASH_HINT));
    }

    @Test
    void trailingBackslashNamesThePropertyAndExplainsTheBackslash() {
        var e = assertThrows(IllegalArgumentException.class, () -> insert("{\"path\": \"x\\").run(runContextFactory.of()));

        assertThat(e.getMessage(), startsWith("`document` is not a valid JSON object: "));
        assertThat(e.getMessage(), endsWith(BACKSLASH_HINT));
    }

    @Test
    void integerAboveTheInt64RangeSuggestsDecimal128() {
        var e = assertThrows(IllegalArgumentException.class, () -> insert("{\"a\": 12345678901234567890}").run(runContextFactory.of()));

        assertThat(e.getMessage(), is(
            "`document` is not a valid JSON object: For input string: \"12345678901234567890\". "
                + "An integer must fit in 64 bits: write a larger one as {\"$numberDecimal\": \"12345678901234567890\"} or as a string"
        ));
    }

    @Test
    void malformedJsonWithoutABackslashHasNoHint() {
        var e = assertThrows(IllegalArgumentException.class, () -> insert("{\"a\": 1").run(runContextFactory.of()));

        assertThat(e.getMessage(), is("`document` is not a valid JSON object: JSON reader was expecting a name but found '<eof>'."));
    }

    @Test
    void filterThatRendersToAnEmptyStringIsNamed() {
        var e = assertThrows(
            IllegalArgumentException.class,
            () -> find("{{ empty }}", null, null).run(runContextFactory.of(Map.of("empty", "")))
        );

        assertThat(e.getMessage(), is("`filter` rendered to an empty string, which isn't a JSON object: check the expression it's rendered from"));
    }

    @Test
    void findNamesProjectionAndSort() {
        var projection = assertThrows(IllegalArgumentException.class, () -> find(null, " ", null).run(runContextFactory.of()));
        var sort = assertThrows(IllegalArgumentException.class, () -> find(null, null, "{\"a\": }").run(runContextFactory.of()));

        assertThat(projection.getMessage(), startsWith("`projection` rendered to an empty string"));
        assertThat(sort.getMessage(), startsWith("`sort` is not a valid JSON object: "));
    }

    private Update update(Object filter, Object document) {
        return Update.builder()
            .id(IdUtils.create())
            .type(Update.class.getName())
            .connection(connection())
            .database(Property.ofValue("test"))
            .collection(Property.ofValue("docs"))
            .filter(filter)
            .document(document)
            .build();
    }

    @Test
    void updateNamesFilterAndDocument() {
        var badFilter = update("{\"path\": \"C:\\users\"}", "{\"$set\": {\"a\": 1}}");
        var badDocument = update("{\"a\": 1}", "");

        assertThat(
            assertThrows(IllegalArgumentException.class, () -> badFilter.run(runContextFactory.of())).getMessage(),
            startsWith("`filter` is not a valid JSON object: ")
        );
        assertThat(
            assertThrows(IllegalArgumentException.class, () -> badDocument.run(runContextFactory.of())).getMessage(),
            startsWith("`document` rendered to an empty string")
        );
    }

    @Test
    void deleteNamesTheFilter() {
        var delete = Delete.builder()
            .id(IdUtils.create())
            .type(Delete.class.getName())
            .connection(connection())
            .database(Property.ofValue("test"))
            .collection(Property.ofValue("docs"))
            .filter("[1, 2]")
            .build();

        var e = assertThrows(IllegalArgumentException.class, () -> delete.run(runContextFactory.of()));

        assertThat(e.getMessage(), startsWith("`filter` is not a valid JSON object: "));
    }
}
