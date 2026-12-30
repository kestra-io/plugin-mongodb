package io.kestra.plugin.mongodb;

import java.net.SocketException;
import java.util.Map;
import java.util.UUID;

import javax.net.ssl.SSLHandshakeException;

import org.bson.BsonBinary;
import org.bson.BsonDateTime;
import org.bson.BsonDecimal128;
import org.bson.BsonDocument;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonObjectId;
import org.bson.BsonString;
import org.bson.UuidRepresentation;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.mongodb.MongoSocketReadException;
import com.mongodb.MongoSocketWriteException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.ServerAddress;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Pins the String form of every kind of document id reported by InsertOne and Update.
 */
class MongoDbServiceTest {
    private static final UUID UUID_VALUE = UUID.fromString("3b241101-e2bb-4255-8caf-4136c566a962");

    @Test
    void scalarIds() {
        assertThat(MongoDbService.toIdString(new BsonObjectId(new ObjectId("60930c39a982931c20ef6cd6"))), is("60930c39a982931c20ef6cd6"));
        assertThat(MongoDbService.toIdString(new BsonString("user-42")), is("user-42"));
        assertThat(MongoDbService.toIdString(new BsonInt32(42)), is("42"));
        assertThat(MongoDbService.toIdString(new BsonInt64(9_007_199_254_740_993L)), is("9007199254740993"));
        assertThat(MongoDbService.toIdString(new BsonDouble(1.5)), is("1.5"));
        assertThat(MongoDbService.toIdString(new BsonDecimal128(Decimal128.parse("1234567890123456789012345678901234"))), is("1234567890123456789012345678901234"));
    }

    @Test
    void standardUuidIsItsCanonicalString() {
        assertThat(MongoDbService.toIdString(new BsonBinary(UUID_VALUE, UuidRepresentation.STANDARD)), is("3b241101-e2bb-4255-8caf-4136c566a962"));
    }

    @Test
    void legacyUuidAndOtherBinariesStayRaw() {
        assertThat(
            MongoDbService.toIdString(new BsonBinary(UUID_VALUE, UuidRepresentation.JAVA_LEGACY)),
            is("{\"$binary\": {\"base64\": \"VUK74gERJDtiqWbFNkGvjA==\", \"subType\": \"03\"}}")
        );
        assertThat(
            MongoDbService.toIdString(new BsonBinary(new byte[] { 1, 2, 3 })),
            is("{\"$binary\": {\"base64\": \"AQID\", \"subType\": \"00\"}}")
        );
    }

    @Test
    void mapKeepsTheBinarySubtype() {
        assertThat(MongoDbService.map(new BsonBinary(new byte[] { 1, 2, 3 }), MongoDbService.ObjectIdFormat.HEX), is(new byte[] { 1, 2, 3 }));
        assertThat(
            MongoDbService.map(new BsonBinary(UUID_VALUE, UuidRepresentation.STANDARD), MongoDbService.ObjectIdFormat.HEX),
            is(Map.of("$uuid", "3b241101-e2bb-4255-8caf-4136c566a962"))
        );
        assertThat(
            MongoDbService.map(new BsonBinary(UUID_VALUE, UuidRepresentation.JAVA_LEGACY), MongoDbService.ObjectIdFormat.HEX),
            is(Map.of("$binary", Map.of("base64", "VUK74gERJDtiqWbFNkGvjA==", "subType", "03")))
        );
        assertThat(
            MongoDbService.map(new BsonBinary((byte) 0x80, new byte[] { 1, 2, 3 }), MongoDbService.ObjectIdFormat.HEX),
            is(Map.of("$binary", Map.of("base64", "AQID", "subType", "80")))
        );
    }

    @Test
    void otherTypesAreRelaxedExtendedJson() {
        assertThat(
            MongoDbService.toIdString(new BsonDocument("a", new BsonInt32(1)).append("b", new BsonString("x\"y"))),
            is("{\"a\": 1, \"b\": \"x\\\"y\"}")
        );
        assertThat(MongoDbService.toIdString(new BsonDateTime(1_704_067_200_000L)), is("{\"$date\": \"2024-01-01T00:00:00Z\"}"));
    }

    @Test
    void closedConnectionIsRecognizedInTheErrorAndItsCauses() {
        var closed = new MongoSocketReadException("Prematurely reached end of stream", new ServerAddress());

        assertThat(MongoDbService.isClosedConnection(closed), is(true));
        assertThat(MongoDbService.isClosedConnection(new RuntimeException(closed)), is(true));
        // the monitoring connection's error only appears in the cluster view of a server selection timeout
        assertThat(
            MongoDbService.isClosedConnection(
                new MongoTimeoutException(
                    """
                        Timed out while waiting for a server that matches ReadPreferenceServerSelector{readPreference=primary}. Client view of cluster state is \
                        {type=UNKNOWN, servers=[{address=mongo:27017, type=UNKNOWN, state=CONNECTING, exception={com.mongodb.MongoSocketReadException: Prematurely reached end of stream}}]"""
                )
            ), is(true)
        );
    }

    // over TLS (tls=true, or mongodb+srv), the JDK reports the closed connection as a handshake that the server ended
    @Test
    void closedTlsConnectionIsRecognizedInTheErrorAndInAServerSelectionTimeout() {
        var handshake = new MongoSocketWriteException("Exception sending message", new ServerAddress(), new SSLHandshakeException("Remote host terminated the handshake"));

        assertThat(MongoDbService.isClosedConnection(handshake), is(true));
        assertThat(
            MongoDbService.isClosedConnection(
                new MongoTimeoutException(
                    """
                        Timed out while waiting for a server that matches ReadPreferenceServerSelector{readPreference=primary}. Client view of cluster state is \
                        {type=UNKNOWN, servers=[{address=mongo:27017, type=UNKNOWN, state=CONNECTING, exception={com.mongodb.MongoSocketWriteException: Exception sending message}, \
                        caused by {javax.net.ssl.SSLHandshakeException: Remote host terminated the handshake}, caused by {java.io.EOFException: SSL peer shut down incorrectly}}]"""
                )
            ), is(true)
        );
    }

    @Test
    void otherConnectionErrorsAreNotReportedAsAClosedConnection() {
        var reset = new MongoSocketReadException("Exception receiving message", new ServerAddress(), new SocketException("Connection reset"));
        var refused = new MongoTimeoutException(
            """
                Timed out while waiting for a server that matches WritableServerSelector. Client view of cluster state is \
                {type=UNKNOWN, servers=[{address=mongo:27017, type=UNKNOWN, state=CONNECTING, exception={com.mongodb.MongoSocketOpenException: Exception opening socket}}]"""
        );
        // a TLS handshake that fails for another reason, such as an untrusted certificate, is not a closed connection
        var untrusted = new MongoSocketWriteException(
            "Exception sending message", new ServerAddress(), new SSLHandshakeException(
                "PKIX path building failed: sun.security.provider.certpath.SunCertPathBuilderException: unable to find valid certification path to requested target"
            )
        );

        assertThat(MongoDbService.isClosedConnection(reset), is(false));
        assertThat(MongoDbService.isClosedConnection(refused), is(false));
        assertThat(MongoDbService.isClosedConnection(untrusted), is(false));
        assertThat(MongoDbService.withClosedConnectionHint(refused), sameInstance(refused));
        assertThat(MongoDbService.errorMessage(refused), is(refused.getMessage()));
    }

    @Test
    void closedConnectionErrorNamesTheLikelyCausesAndKeepsTheDriverError() {
        var closed = new MongoSocketReadException("Prematurely reached end of stream", new ServerAddress());

        var e = MongoDbService.withClosedConnectionHint(closed);

        assertThat(
            e.getMessage(), is(
                """
                    MongoDB closed the connection without replying. Likely causes: it has reached its connection limit (`net.maxIncomingConnections`), \
                    it requires TLS and the connection doesn't use it, the connection uses TLS (`tls=true`, `mongodb+srv`, `caCertificate` or \
                    `clientCertificate`) and MongoDB has TLS disabled, it requires a client certificate and `clientCertificate` is missing or not trusted, \
                    or it stopped or restarted. Check the MongoDB server log: Prematurely reached end of stream"""
            )
        );
        assertThat(e.getCause(), sameInstance(closed));
    }
}
