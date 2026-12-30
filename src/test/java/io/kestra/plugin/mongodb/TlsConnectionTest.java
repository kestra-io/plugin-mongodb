package io.kestra.plugin.mongodb;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.Callable;

import org.junit.jupiter.api.Test;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Connects to a TLS-only MongoDB whose certificate comes from a private CA and that requires a client certificate from
 * that CA, which neither the JVM trust store nor a URI option can set up.
 */
@KestraTest
@Testcontainers
class TlsConnectionTest {
    private static final String HOST = DockerClientFactory.instance().dockerHostIpAddress();
    private static final TestCertificates.Issued CA = TestCertificates.ca("Kestra test CA");
    private static final TestCertificates.Issued SERVER = TestCertificates.server(CA, List.of(HOST, "localhost", "127.0.0.1"));
    private static final TestCertificates.Issued CLIENT = TestCertificates.client(CA, "kestra");
    private static final TestCertificates.Issued OTHER_CA = TestCertificates.ca("Other CA");

    private static final String DATABASE = "ut_%s".formatted(IdUtils.create().toLowerCase(Locale.ROOT));

    @Container
    private static final GenericContainer<?> MONGO = mongo(SERVER);

    @Container
    private static final GenericContainer<?> MONGO_OF_ANOTHER_HOST = mongo(TestCertificates.server(CA, List.of("mongo.example.com")));

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void readsAndWritesWithACaAndAClientCertificate() throws Exception {
        var runContext = runContextFactory.of(Map.of());
        var connection = connection(uri("")).build();

        InsertOne.builder()
            .id(IdUtils.create())
            .type(InsertOne.class.getName())
            .connection(connection)
            .database(Property.ofValue(DATABASE))
            .collection(Property.ofValue("insert"))
            .document(Map.of("_id", "tls", "ok", true))
            .build()
            .run(runContext);

        var output = find(connection, "insert").run(runContext);

        assertThat(output.getSize(), is(1L));
    }

    @Test
    void triggerPollsWithACaAndAClientCertificate() throws Exception {
        var collection = "trigger";
        InsertOne.builder()
            .id(IdUtils.create())
            .type(InsertOne.class.getName())
            .connection(connection(uri("")).build())
            .database(Property.ofValue(DATABASE))
            .collection(Property.ofValue(collection))
            .document(Map.of("_id", "tls"))
            .build()
            .run(runContextFactory.of(Map.of()));

        var trigger = Trigger.builder()
            .id("watch_%s".formatted(IdUtils.create()))
            .type(Trigger.class.getName())
            .connection(connection(uri("")).build())
            .database(Property.ofValue(DATABASE))
            .collection(Property.ofValue(collection))
            .build();
        var context = TestsUtils.mockTrigger(runContextFactory, trigger);

        assertThat(trigger.evaluate(context.getKey(), context.getValue()).isPresent(), is(true));
    }

    @Test
    void failsWhenTheServerCertificateIsForAnotherHost() {
        var runContext = runContextFactory.of(Map.of());
        var find = find(connection(uri(MONGO_OF_ANOTHER_HOST, "")).build(), "absent");

        var error = assertThrows(Exception.class, () -> find.run(runContext));

        assertThat(error.getMessage(), allOf(containsString("No subject alternative"), containsString(HOST)));
    }

    @Test
    void failsWithTheCaCertificateOfAnotherCa() {
        var runContext = runContextFactory.of(Map.of());
        var find = find(connection(uri("")).caCertificate(Property.ofValue(OTHER_CA.certificatePem())).build(), "absent");

        var error = assertThrows(Exception.class, () -> find.run(runContext));

        assertThat(error.getMessage(), containsString("PKIX path building failed"));
    }

    @Test
    void failsWithoutTheClientCertificate() {
        var runContext = runContextFactory.of(Map.of());
        var find = find(connection(uri("")).clientCertificate(null).clientKey(null).build(), "absent");

        var error = assertThrows(Exception.class, () -> find.run(runContext));

        // a closed connection surfaces as a read or a write error, depending on timing
        assertThat(error.getMessage(), anyOf(containsString("MongoSocketReadException"), containsString("MongoSocketWriteException")));
        assertThat(MONGO.getLogs(), containsString("No SSL certificate provided by peer; connection rejected"));
    }

    @Test
    void warnsInTheTaskLogWhenTheUriSetsAnIgnoredTlsOption() throws Exception {
        var runContext = runContextFactory.of(Map.of());
        var find = find(connection(uri("tls=true&tlsCAFile=/certs/ca.pem&tlsCertificateKeyFile=/certs/client.pem")).build(), "absent");

        var warnings = warnings(runContext, () -> find.run(runContext));

        assertThat(
            warnings, contains(
                allOf(
                    containsString("remove them: tlsCAFile, tlsCertificateKeyFile."),
                    containsString("`caCertificate` instead of `tlsCAFile`"),
                    containsString("`clientCertificate` and `clientKey` instead of `tlsCertificateKeyFile`"),
                    not(containsString(HOST))
                )
            )
        );
    }

    @Test
    void namesNoPropertyForAnIgnoredTlsOptionWithoutAReplacement() throws Exception {
        var runContext = runContextFactory.of(Map.of());
        var find = find(connection(uri("tlsDisableOCSPEndpointCheck=true")).build(), "absent");

        var warnings = warnings(runContext, () -> find.run(runContext));

        assertThat(warnings, contains(allOf(containsString("remove them: tlsDisableOCSPEndpointCheck."), not(containsString("Certificate`")))));
    }

    @Test
    void doesNotWarnWithoutAnIgnoredTlsOption() throws Exception {
        var runContext = runContextFactory.of(Map.of());
        var find = find(connection(uri("tls=true&tlsAllowInvalidHostnames=false")).build(), "absent");

        assertThat(warnings(runContext, () -> find.run(runContext)), is(List.of()));
    }

    private static GenericContainer<?> mongo(TestCertificates.Issued server) {
        return new GenericContainer<>(DockerImageName.parse("mongo:9.0"))
            .withCopyToContainer(Transferable.of(server.certificatePem() + server.keyPem(), 0644), "/etc/mongo-tls/server.pem")
            .withCopyToContainer(Transferable.of(CA.certificatePem(), 0644), "/etc/mongo-tls/ca.pem")
            .withCommand("mongod", "--bind_ip_all", "--tlsMode", "requireTLS", "--tlsCertificateKeyFile", "/etc/mongo-tls/server.pem", "--tlsCAFile", "/etc/mongo-tls/ca.pem")
            .withExposedPorts(27017)
            .waitingFor(Wait.forLogMessage(".*Waiting for connections.*", 1));
    }

    private static String uri(String options) {
        return uri(MONGO, options);
    }

    private static String uri(GenericContainer<?> mongo, String options) {
        return "mongodb://%s:%d/?serverSelectionTimeoutMS=5000%s".formatted(HOST, mongo.getMappedPort(27017), options.isEmpty() ? "" : "&" + options);
    }

    private static MongoDbConnection.MongoDbConnectionBuilder<?, ?> connection(String uri) {
        return MongoDbConnection.builder()
            .uri(Property.ofValue(uri))
            .caCertificate(Property.ofValue(CA.certificatePem()))
            .clientCertificate(Property.ofValue(CLIENT.certificatePem()))
            .clientKey(Property.ofValue(CLIENT.keyPem()));
    }

    private static Find find(MongoDbConnection connection, String collection) {
        return Find.builder()
            .id(IdUtils.create())
            .type(Find.class.getName())
            .connection(connection)
            .database(Property.ofValue(DATABASE))
            .collection(Property.ofValue(collection))
            .build();
    }

    private static List<String> warnings(RunContext runContext, Callable<?> action) throws Exception {
        var logger = (Logger) runContext.logger();
        var appender = new ListAppender<ILoggingEvent>();
        appender.start();
        logger.addAppender(appender);

        try {
            action.call();
        } finally {
            logger.detachAppender(appender);
        }

        return appender.list.stream()
            .filter(event -> event.getLevel() == Level.WARN)
            .map(ILoggingEvent::getFormattedMessage)
            .toList();
    }
}
