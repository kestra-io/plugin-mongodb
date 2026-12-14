package io.kestra.plugin.mongodb;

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

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void namesTheTlsOptionsTheDriverIgnoresOnce() {
        var uri = "mongodb://user:secret@h1:27017,h2/db?tls=true&TLSCAFILE=/certs/ca.pem&tlsCertificateKeyFile=/certs/client.pem"
            + "&tlsAllowInvalidHostnames=true&tlsInsecure=true&tlsAllowInvalidCertificates=true&tlsCAFile=/again";

        assertThat(MongoDbTls.ignoredUriOptions(uri), contains("tlsCAFile", "tlsCertificateKeyFile", "tlsAllowInvalidCertificates"));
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
        var connection = MongoDbConnection.builder()
            .uri(Property.ofValue("mongodb://localhost:27017/?tls=false"))
            .caCertificate(Property.ofValue(CA.certificatePem()))
            .build();

        var error = assertThrows(IllegalArgumentException.class, () -> connection.clientSettings(runContext));

        assertThat(error.getMessage(), containsString("remove `tls=false` from `uri`"));
    }
}
