package io.kestra.plugin.mongodb;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import org.bson.BsonArray;
import org.bson.BsonBinary;
import org.bson.BsonDocument;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.mongodb.MongoClientSettings;
import com.mongodb.ServerAddress;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.connection.ClusterConnectionMode;
import com.mongodb.connection.ClusterSettings;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;

/**
 * Records the server sessions used by one MongoDB client, so that a killed task or trigger can stop its operations on
 * the server.
 *
 * <p>
 * Closing a client does not stop an operation the server is already running: the blocked driver call only returns
 * once the server is done, and a write keeps modifying documents until then. The driver sends a session id
 * ({@code lsid}) with every command; this listener records it together with the server the command went to, and
 * {@link #killSessions()} sends {@code killSessions} for the recorded ids to each of those servers, which makes them
 * interrupt their in-progress operations and close their cursors, so the blocked call fails promptly. A server only
 * stops the operations it runs itself, so a read sent to a secondary has to be killed on that secondary.
 *
 * <p>
 * Writes applied before the kill are not rolled back. If the deployment does not support {@code killSessions} (for
 * example Atlas M0 and Flex clusters), the command fails and only closing the client remains.
 */
final class MongoDbSessionKiller implements CommandListener {
    private static final Logger log = LoggerFactory.getLogger(MongoDbSessionKiller.class);

    private final MongoClientSettings settings;
    private final Set<ServerSession> sessions = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean killed = new AtomicBoolean();

    MongoDbSessionKiller(MongoClientSettings settings) {
        this.settings = settings;
    }

    @Override
    public void commandStarted(CommandStartedEvent event) {
        // the command document is only readable during this callback, the binary id is a copy
        if (event.getCommand().get("lsid") instanceof BsonDocument lsid && lsid.get("id") instanceof BsonBinary id) {
            this.sessions.add(new ServerSession(event.getConnectionDescription().getServerAddress(), new BsonDocument("id", id)));
        }
    }

    /**
     * Sends {@code killSessions} to every server that ran a command of the recorded sessions; only the first call does
     * anything.
     *
     * <p>
     * Each server gets the command through a short-lived direct connection built from the same settings, so it
     * authenticates as the same user (a user can only kill their own sessions) and does not depend on the killed
     * client, which may already be closed or have no free connection. Behind a load balancer, the command goes through
     * the balancer instead.
     *
     * <p>
     * This is a blocking round trip with no client-side timeout: call it from a background thread, never from the
     * worker thread. It never throws.
     */
    void killSessions() {
        if (!this.killed.compareAndSet(false, true)) {
            return;
        }

        // grouping never yields an empty list: an empty array would kill every session of the user, not none
        Map<ServerAddress, List<BsonDocument>> idsByServer = this.sessions.stream()
            .collect(Collectors.groupingBy(ServerSession::server, Collectors.mapping(ServerSession::id, Collectors.toList())));

        // in parallel, so that a server that cannot be reached does not hold back the kill on the others
        try (ExecutorService killers = Executors.newVirtualThreadPerTaskExecutor()) {
            idsByServer.forEach((server, ids) -> killers.execute(() -> this.killSessionsOn(server, ids)));
        }
    }

    private void killSessionsOn(ServerAddress server, List<BsonDocument> ids) {
        try (MongoClient killer = MongoClients.create(this.settingsFor(server))) {
            killer.getDatabase("admin").runCommand(new BsonDocument("killSessions", new BsonArray(ids)));
        } catch (Exception e) {
            log.warn("Could not kill the MongoDB sessions of a killed task or trigger on {}, so its operation may still be running there: {}", server, e.getMessage());
            log.debug("Failed to kill MongoDB sessions on {} during kill()", server, e);
            // killing sessions is best-effort, never fail kill()
        }
    }

    private MongoClientSettings settingsFor(ServerAddress server) {
        ClusterSettings cluster = this.settings.getClusterSettings();
        // a load balancer only accepts load-balanced connections and picks the server itself
        if (cluster.getMode() == ClusterConnectionMode.LOAD_BALANCED) {
            return this.settings;
        }

        return MongoClientSettings.builder(this.settings)
            .applyToClusterSettings(
                builder -> builder.applySettings(
                    ClusterSettings.builder()
                        .hosts(List.of(server))
                        .mode(ClusterConnectionMode.SINGLE)
                        .serverSelectionTimeout(cluster.getServerSelectionTimeout(TimeUnit.MILLISECONDS), TimeUnit.MILLISECONDS)
                        .build()
                )
            )
            .build();
    }

    private record ServerSession(ServerAddress server, BsonDocument id) {
    }
}
