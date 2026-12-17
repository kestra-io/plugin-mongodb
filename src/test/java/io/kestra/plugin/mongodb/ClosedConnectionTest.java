package io.kestra.plugin.mongodb;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import com.mongodb.MongoException;
import com.mongodb.MongoSocketReadException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.ServerAddress;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.storages.StorageInterface;
import io.kestra.core.tenant.TenantService;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * No container: a local socket stands in for a MongoDB that has reached its connection limit, which accepts each
 * connection and closes it without replying. The driver then only reports "Prematurely reached end of stream", inside
 * a server selection timeout (or, with tls=true, "Remote host terminated the handshake"), so every task and the trigger
 * must name the likely causes.
 */
@KestraTest
class ClosedConnectionTest {
    private static final List<Socket> ACCEPTED = new CopyOnWriteArrayList<>();

    private static ServerSocket server;

    @Inject
    private RunContextFactory runContextFactory;

    @Inject
    private StorageInterface storageInterface;

    @BeforeAll
    static void startServer() throws IOException {
        server = new ServerSocket();
        server.bind(new InetSocketAddress("127.0.0.1", 0));

        var acceptor = new Thread(() ->
        {
            while (!server.isClosed()) {
                try {
                    var socket = server.accept();
                    ACCEPTED.add(socket);
                    // closes its side before reading the driver's hello, as mongod does, so the driver reads the end of the stream
                    socket.shutdownOutput();
                } catch (IOException e) {
                    // the server was closed, which ends the loop; any other error only affects this connection
                }
            }
        }, "closing-mongodb");
        acceptor.setDaemon(true);
        acceptor.start();
    }

    @AfterAll
    static void stopServer() throws IOException {
        server.close();
        for (var socket : ACCEPTED) {
            socket.close();
        }
    }

    private static MongoDbConnection connection() {
        return connection("");
    }

    private static MongoDbConnection connection(String options) {
        return MongoDbConnection.builder()
            .uri(Property.ofValue("mongodb://127.0.0.1:%d/?serverSelectionTimeoutMS=1500%s".formatted(server.getLocalPort(), options)))
            .build();
    }

    private static void assertNamesTheLikelyCauses(Exception e) {
        assertNamesTheLikelyCauses(e, "Prematurely reached end of stream");
    }

    // the server selection timeout keeps its own message after the hint, and stays the cause
    private static void assertNamesTheLikelyCauses(Exception e, String driverError) {
        assertThat(e.getMessage(), startsWith(MongoDbService.CLOSED_CONNECTION_HINT + ": Timed out while waiting for a server"));
        assertThat(e.getMessage(), containsString(driverError));
        assertThat(e.getCause(), instanceOf(MongoTimeoutException.class));
    }

    @Test
    void find() {
        var find = Find.builder()
            .id(IdUtils.create())
            .type(Find.class.getName())
            .connection(connection())
            .database(Property.ofValue("test"))
            .collection(Property.ofValue("docs"))
            .build();

        assertNamesTheLikelyCauses(assertThrows(MongoException.class, () -> find.run(runContextFactory.of())));
    }

    // the server closes before the TLS handshake completes, so no certificate is needed
    @Test
    void findOverTls() {
        var find = Find.builder()
            .id(IdUtils.create())
            .type(Find.class.getName())
            .connection(connection("&tls=true"))
            .database(Property.ofValue("test"))
            .collection(Property.ofValue("docs"))
            .build();

        assertNamesTheLikelyCauses(assertThrows(MongoException.class, () -> find.run(runContextFactory.of())), "Remote host terminated the handshake");
    }

    @Test
    void aggregate() {
        var aggregate = Aggregate.builder()
            .id(IdUtils.create())
            .type(Aggregate.class.getName())
            .connection(connection())
            .database(Property.ofValue("test"))
            .collection(Property.ofValue("docs"))
            .build();

        assertNamesTheLikelyCauses(assertThrows(MongoException.class, () -> aggregate.run(runContextFactory.of())));
    }

    @Test
    void insertOne() {
        var insert = InsertOne.builder()
            .id(IdUtils.create())
            .type(InsertOne.class.getName())
            .connection(connection())
            .database(Property.ofValue("test"))
            .collection(Property.ofValue("docs"))
            .document(Map.of("a", 1))
            .build();

        assertNamesTheLikelyCauses(assertThrows(MongoException.class, () -> insert.run(runContextFactory.of())));
    }

    @Test
    void update() {
        var update = Update.builder()
            .id(IdUtils.create())
            .type(Update.class.getName())
            .connection(connection())
            .database(Property.ofValue("test"))
            .collection(Property.ofValue("docs"))
            .filter(Map.of("a", 1))
            .document(Map.of("$set", Map.of("b", 2)))
            .build();

        assertNamesTheLikelyCauses(assertThrows(MongoException.class, () -> update.run(runContextFactory.of())));
    }

    @Test
    void delete() {
        var delete = Delete.builder()
            .id(IdUtils.create())
            .type(Delete.class.getName())
            .connection(connection())
            .database(Property.ofValue("test"))
            .collection(Property.ofValue("docs"))
            .filter(Map.of("a", 1))
            .build();

        assertNamesTheLikelyCauses(assertThrows(MongoException.class, () -> delete.run(runContextFactory.of())));
    }

    @Test
    void load() throws Exception {
        var load = Load.builder()
            .id(IdUtils.create())
            .type(Load.class.getName())
            .connection(connection())
            .database(Property.ofValue("test"))
            .collection(Property.ofValue("docs"))
            .from(Property.ofValue(upload("{\"a\": 1}\n").toString()))
            .build();

        var e = assertThrows(RunnableTaskException.class, () -> load.run(runContextFactory.of()));

        assertThat(e.getMessage(), containsString("(0 records applied before it): " + MongoDbService.CLOSED_CONNECTION_HINT + ": Timed out while waiting for a server"));
        assertThat(e.getMessage(), containsString("Prematurely reached end of stream"));
    }

    @Test
    void trigger() {
        var trigger = Trigger.builder()
            .id("watch_" + IdUtils.create())
            .type(Trigger.class.getName())
            .connection(connection())
            .database(Property.ofValue("test"))
            .collection(Property.ofValue("docs"))
            .build();
        var context = TestsUtils.mockTrigger(runContextFactory, trigger);

        assertNamesTheLikelyCauses(assertThrows(MongoException.class, () -> trigger.evaluate(context.getKey(), context.getValue())));
    }

    // the operation's own connection was closed while the monitoring one stayed open: the write may have been sent
    @Test
    void writeWithUnknownOutcome() {
        var closed = new MongoSocketReadException("Prematurely reached end of stream", new ServerAddress());
        var insert = InsertOne.builder()
            .id(IdUtils.create())
            .type(InsertOne.class.getName())
            .connection(FailingWriteConnection.builder().uri(connection().getUri()).failure(closed).build())
            .database(Property.ofValue("test"))
            .collection(Property.ofValue("docs"))
            .document(Map.of("_id", "doc1"))
            .build();

        var e = assertThrows(IllegalStateException.class, () -> insert.run(runContextFactory.of()));

        assertThat(e.getMessage(), startsWith("The insert failed before MongoDB confirmed it"));
        assertThat(e.getMessage(), endsWith(": " + MongoDbService.CLOSED_CONNECTION_HINT + ": Prematurely reached end of stream"));
    }

    private URI upload(String content) throws Exception {
        try (var input = new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8))) {
            return storageInterface.put(TenantService.MAIN_TENANT, null, URI.create("/%s.ion".formatted(IdUtils.create())), input);
        }
    }
}
