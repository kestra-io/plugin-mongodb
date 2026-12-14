package io.kestra.plugin.mongodb;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.event.CommandListener;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@NoArgsConstructor
@Getter
public class MongoDbConnection {
    @Schema(
        title = "Connection string to MongoDB server",
        description = """
            [URL format](https://docs.mongodb.com/manual/reference/connection-string/) like `mongodb://mongodb0.example.com:27017`.

            A TLS connection trusts the certificates of the Kestra JVM trust store, unless `caCertificate` is set. The MongoDB Java driver ignores the `tlsCAFile`, `tlsCertificateKeyFile`, `tlsCertificateKeyFilePassword`, `tlsAllowInvalidCertificates`, `tlsDisableOCSPEndpointCheck` and `tlsDisableCertificateRevocationCheck` options, so the task or trigger logs a warning when the URI sets one of them: set `caCertificate`, `clientCertificate` and `clientKey` instead. `tlsInsecure=true` only turns off hostname verification, like `tlsAllowInvalidHostnames=true`."""
    )
    @NotNull
    @PluginProperty(secret = true)
    private Property<@NotEmpty String> uri;

    @Schema(
        title = "CA certificate to trust",
        description = """
            PEM certificate of the CA that signed the MongoDB server's certificate, or several PEM certificates one after the other, for example `{{ read('ca.pem') }}`. When set, the connection uses TLS and trusts only these certificates instead of the Kestra JVM trust store. Use it in place of the `tlsCAFile` URI option, which the MongoDB Java driver ignores."""
    )
    @PluginProperty(group = "connection")
    private Property<String> caCertificate;

    @Schema(
        title = "Client certificate",
        description = """
            PEM certificate that the connection presents to the MongoDB server, followed by its intermediate CA certificates if any, for X.509 authentication or a server that requires client certificates. Needs `clientKey`, and uses TLS. Use it with `clientKey` in place of the `tlsCertificateKeyFile` URI option, which the MongoDB Java driver ignores."""
    )
    @PluginProperty(group = "connection")
    private Property<String> clientCertificate;

    @Schema(
        title = "Private key of the client certificate",
        description = """
            Unencrypted PKCS #8 PEM private key (`-----BEGIN PRIVATE KEY-----`) of `clientCertificate`, RSA or EC, for example `{{ secret('MONGODB_CLIENT_KEY') }}`. Convert a key in another format with `openssl pkcs8 -topk8 -nocrypt -in key.pem`."""
    )
    @ToString.Exclude
    @PluginProperty(group = "connection", secret = true)
    private Property<String> clientKey;

    MongoClientSettings clientSettings(RunContext runContext) throws IllegalVariableEvaluationException {
        var connectionString = new ConnectionString(runContext.render(uri).as(String.class).orElseThrow());
        var builder = MongoClientSettings.builder().applyConnectionString(connectionString);

        var rCaCertificate = runContext.render(caCertificate).as(String.class).orElse(null);
        var rClientCertificate = runContext.render(clientCertificate).as(String.class).orElse(null);
        var rClientKey = runContext.render(clientKey).as(String.class).orElse(null);
        if (rCaCertificate == null && rClientCertificate == null && rClientKey == null) {
            return builder.build();
        }

        if (Boolean.FALSE.equals(connectionString.getSslEnabled())) {
            throw new IllegalArgumentException(
                "`caCertificate`, `clientCertificate` and `clientKey` are for a TLS connection, but `uri` turns TLS off: remove `tls=false` from `uri`"
            );
        }

        var sslContext = MongoDbTls.sslContext(rCaCertificate, rClientCertificate, rClientKey);
        return builder
            .applyToSslSettings(ssl -> ssl.enabled(true).context(sslContext))
            .build();
    }

    /**
     * Creates the task's client from {@link #clientSettings(RunContext)} with {@code listener} attached, so the client's
     * server sessions can be recorded and later killed. This is the single place the client is built.
     */
    MongoClient client(RunContext runContext, CommandListener listener) throws IllegalVariableEvaluationException {
        var ignoredOptions = MongoDbTls.ignoredUriOptions(runContext.render(uri).as(String.class).orElseThrow());
        if (!ignoredOptions.isEmpty()) {
            runContext.logger().warn(
                "`uri` sets {}, which the MongoDB Java driver ignores: set `caCertificate` to trust the server's CA, and `clientCertificate` with `clientKey` to present a client certificate",
                String.join(", ", ignoredOptions)
            );
        }

        return MongoClients.create(
            MongoClientSettings.builder(this.clientSettings(runContext))
                .addCommandListener(listener)
                .build()
        );
    }
}
