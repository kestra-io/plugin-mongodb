package io.kestra.plugin.mongodb;

import java.security.spec.InvalidKeySpecException;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The TLS settings of a connection, without a server: see {@link TlsConnectionTest} for the handshakes.
 */
@KestraTest
class MongoDbTlsTest {
    private static final TestCertificates.Issued CA = TestCertificates.ca("Test CA");
    private static final TestCertificates.Issued CLIENT = TestCertificates.client(CA, "kestra");
    private static final TestCertificates.Issued OTHER_CLIENT = TestCertificates.client(CA, "other");
    private static final TestCertificates.Issued EC_CLIENT = TestCertificates.ecClient(CA, "kestra-ec");
    private static final TestCertificates.Issued OTHER_EC_CLIENT = TestCertificates.ecClient(CA, "other-ec");

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void namesTheTlsOptionsTheDriverIgnoresOnce() {
        var uri = "mongodb://user:secret@h1:27017,h2/db?tls=true&TLSCAFILE=/certs/ca.pem&tlsCertificateKeyFile=/certs/client.pem"
            + "&tlsAllowInvalidHostnames=true&tlsInsecure=true&tlsAllowInvalidCertificates=true&tlsCAFile=/again";

        assertThat(MongoDbTls.ignoredUriOptions(uri), contains("tlsCAFile", "tlsCertificateKeyFile", "tlsAllowInvalidCertificates"));
    }

    @Test
    void namesTheIgnoredOptionsBeforeAnAtSign() {
        var uri = "mongodb://localhost:27017/?tls=true&tlsCertificateKeyFile=/c.pem&tlsCertificateKeyFilePassword=p@ss";

        assertThat(MongoDbTls.ignoredUriOptions(uri), contains("tlsCertificateKeyFile", "tlsCertificateKeyFilePassword"));
    }

    @Test
    void findsNoIgnoredOptionOutsideTheOptions() {
        assertThat(MongoDbTls.ignoredUriOptions("mongodb+srv://tlsCAFile:tlsCAFile@cluster.example.com/tlsCAFile"), is(empty()));
        assertThat(MongoDbTls.ignoredUriOptions("mongodb://user:p%3Fss@localhost/db?tls=true&authSource=admin"), is(empty()));
    }

    @Test
    void buildsAContextFromACaAndAClientCertificate() {
        assertThat(MongoDbTls.sslContext(CA.certificatePem(), CLIENT.certificatePem(), CLIENT.keyPem()), notNullValue());
        assertThat(MongoDbTls.sslContext(CA.certificatePem(), null, null), notNullValue());
        assertThat(MongoDbTls.sslContext(null, CLIENT.certificatePem() + CA.certificatePem(), CLIENT.keyPem()), notNullValue());
        assertThat(MongoDbTls.sslContext(null, EC_CLIENT.certificatePem(), EC_CLIENT.keyPem()), notNullValue());
    }

    @Test
    void clientCertificateAndKeyGoTogether() {
        var withoutKey = assertThrows(IllegalArgumentException.class, () -> MongoDbTls.sslContext(null, CLIENT.certificatePem(), null));
        var withoutCertificate = assertThrows(IllegalArgumentException.class, () -> MongoDbTls.sslContext(null, null, CLIENT.keyPem()));

        assertThat(withoutKey.getMessage(), containsString("`clientCertificate` is set without `clientKey`"));
        assertThat(withoutCertificate.getMessage(), containsString("`clientKey` is set without `clientCertificate`"));
    }

    @Test
    void explainsACaCertificateThatIsNotPem() {
        var path = assertThrows(IllegalArgumentException.class, () -> MongoDbTls.sslContext("/certs/ca.pem", null, null));
        var blank = assertThrows(IllegalArgumentException.class, () -> MongoDbTls.sslContext("  ", null, null));

        assertThat(path.getMessage(), allOf(containsString("`caCertificate`"), containsString("-----BEGIN CERTIFICATE-----"), containsString("not to a file path")));
        assertThat(blank.getMessage(), containsString("`caCertificate` rendered to an empty string"));
    }

    @Test
    void explainsAKeyThatIsNotUnencryptedPkcs8() {
        var pkcs1 = assertThrows(IllegalArgumentException.class, () -> MongoDbTls.sslContext(null, CLIENT.certificatePem(), CLIENT.pkcs1KeyPem()));
        var encrypted = assertThrows(
            IllegalArgumentException.class,
            () -> MongoDbTls.sslContext(null, CLIENT.certificatePem(), "-----BEGIN ENCRYPTED PRIVATE KEY-----\nMIIB\n-----END ENCRYPTED PRIVATE KEY-----\n")
        );

        assertThat(pkcs1.getMessage(), allOf(containsString("PKCS #8"), containsString("openssl pkcs8 -topk8 -nocrypt")));
        assertThat(encrypted.getMessage(), allOf(containsString("`clientKey` is encrypted"), containsString("openssl pkcs8 -topk8 -nocrypt")));
    }

    @Test
    void explainsABlankKey() {
        var error = assertThrows(IllegalArgumentException.class, () -> MongoDbTls.sslContext(null, CLIENT.certificatePem(), " "));

        assertThat(error.getMessage(), containsString("`clientKey` rendered to an empty string"));
    }

    @Test
    void explainsADamagedKeyAndKeepsTheCause() {
        var encoded = CLIENT.keyPair().getPrivate().getEncoded();
        var truncated = Base64.getMimeEncoder().encodeToString(Arrays.copyOf(encoded, encoded.length / 2));
        var key = "-----BEGIN PRIVATE KEY-----\n%s\n-----END PRIVATE KEY-----\n".formatted(truncated);

        var error = assertThrows(IllegalArgumentException.class, () -> MongoDbTls.sslContext(null, CLIENT.certificatePem(), key));

        assertThat(error.getMessage(), containsString("`clientKey` is damaged, or is not an RSA or EC private key"));
        assertThat(error.getCause(), instanceOf(InvalidKeySpecException.class));
    }

    @Test
    void explainsAKeyOfAnotherCertificate() {
        var message = containsString("`clientKey` is not the private key of the first certificate in `clientCertificate`");

        var otherRsaKey = assertThrows(IllegalArgumentException.class, () -> MongoDbTls.sslContext(null, CLIENT.certificatePem(), OTHER_CLIENT.keyPem()));
        var otherEcKey = assertThrows(IllegalArgumentException.class, () -> MongoDbTls.sslContext(null, EC_CLIENT.certificatePem(), OTHER_EC_CLIENT.keyPem()));
        var otherAlgorithm = assertThrows(IllegalArgumentException.class, () -> MongoDbTls.sslContext(null, CLIENT.certificatePem(), EC_CLIENT.keyPem()));
        var caFirst = assertThrows(
            IllegalArgumentException.class,
            () -> MongoDbTls.sslContext(null, CA.certificatePem() + CLIENT.certificatePem(), CLIENT.keyPem())
        );

        assertThat(otherRsaKey.getMessage(), message);
        assertThat(otherEcKey.getMessage(), message);
        assertThat(otherAlgorithm.getMessage(), message);
        assertThat(caFirst.getMessage(), message);
    }

    @Test
    void explainsAChainOfUnrelatedCertificates() {
        var chain = CLIENT.certificatePem() + OTHER_CLIENT.certificatePem();

        var error = assertThrows(IllegalArgumentException.class, () -> MongoDbTls.sslContext(null, chain, CLIENT.keyPem()));

        assertThat(error.getMessage(), allOf(containsString("`clientCertificate` is not a valid chain"), containsString("Put the client certificate first")));
    }

    @Test
    void explainsACertificateFileThatAlsoHoldsTheKey() {
        var certificateKeyFile = CLIENT.certificatePem() + CLIENT.keyPem();

        var error = assertThrows(IllegalArgumentException.class, () -> MongoDbTls.sslContext(null, certificateKeyFile, CLIENT.keyPem()));

        assertThat(error.getMessage(), allOf(containsString("`clientCertificate` holds a private key"), containsString("`clientKey`")));
    }

    @Test
    void explainsAMissingUri() {
        var runContext = runContextFactory.of(Map.of());
        var connection = MongoDbConnection.builder().build();

        var error = assertThrows(IllegalArgumentException.class, () -> connection.clientSettings(runContext));

        assertThat(error.getMessage(), containsString("`uri` is not set"));
    }

    @Test
    void certificatesTurnTlsOnForAUriWithoutIt() throws Exception {
        var runContext = runContextFactory.of(Map.of());
        var connection = MongoDbConnection.builder()
            .uri(Property.ofValue("mongodb://localhost:27017"))
            .caCertificate(Property.ofValue(CA.certificatePem()))
            .build();

        assertThat(connection.clientSettings(runContext).getSslSettings().isEnabled(), is(true));
        assertThat(connection.clientSettings(runContext).getSslSettings().getContext(), notNullValue());
    }

    @Test
    void uriAloneKeepsItsTlsSettings() throws Exception {
        var runContext = runContextFactory.of(Map.of());

        var plain = MongoDbConnection.builder().uri(Property.ofValue("mongodb://localhost:27017")).build().clientSettings(runContext);
        var tls = MongoDbConnection.builder().uri(Property.ofValue("mongodb://localhost:27017/?tls=true")).build().clientSettings(runContext);

        assertThat(plain.getSslSettings().isEnabled(), is(false));
        assertThat(tls.getSslSettings().isEnabled(), is(true));
        assertThat(tls.getSslSettings().getContext(), nullValue());
    }

    @Test
    void certificatesFailWhenTheUriTurnsTlsOff() {
        var runContext = runContextFactory.of(Map.of());

        for (var option : List.of("tls=false", "ssl=false")) {
            var connection = MongoDbConnection.builder()
                .uri(Property.ofValue("mongodb://localhost:27017/?" + option))
                .caCertificate(Property.ofValue(CA.certificatePem()))
                .build();

            var error = assertThrows(IllegalArgumentException.class, () -> connection.clientSettings(runContext), option);

            assertThat(option, error.getMessage(), containsString("remove `tls=false` or `ssl=false` from `uri`"));
        }
    }
}
