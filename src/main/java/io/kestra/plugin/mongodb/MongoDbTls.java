package io.kestra.plugin.mongodb;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.KeyStoreException;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.Signature;
import java.security.SignatureException;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.spec.InvalidKeySpecException;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;

/**
 * Builds the TLS context of a connection from PEM properties, and finds the TLS options of a connection string that the
 * MongoDB Java driver ignores.
 */
final class MongoDbTls {
    // keyed by the lower case name, as the driver reads option names case-insensitively
    private static final Map<String, String> IGNORED_URI_OPTIONS = Map.of(
        "tlscafile", "tlsCAFile",
        "tlscertificatekeyfile", "tlsCertificateKeyFile",
        "tlscertificatekeyfilepassword", "tlsCertificateKeyFilePassword",
        "tlsallowinvalidcertificates", "tlsAllowInvalidCertificates",
        "tlsdisableocspendpointcheck", "tlsDisableOCSPEndpointCheck",
        "tlsdisablecertificaterevocationcheck", "tlsDisableCertificateRevocationCheck"
    );

    private static final Pattern PRIVATE_KEY = Pattern.compile("-----BEGIN PRIVATE KEY-----(.+?)-----END PRIVATE KEY-----", Pattern.DOTALL);
    private static final char[] KEY_PASSWORD = new char[0];

    private MongoDbTls() {
    }

    /**
     * Returns the TLS options of {@code uri} that the driver drops, in the order they appear.
     */
    static List<String> ignoredUriOptions(String uri) {
        var optionsStart = uri.indexOf('?');
        if (optionsStart < 0) {
            return List.of();
        }

        var ignored = new LinkedHashSet<String>();
        for (var option : uri.substring(optionsStart + 1).split("[&;]")) {
            var name = option.split("=", 2)[0].toLowerCase(Locale.ROOT);
            if (IGNORED_URI_OPTIONS.containsKey(name)) {
                ignored.add(IGNORED_URI_OPTIONS.get(name));
            }
        }
        return List.copyOf(ignored);
    }

    /**
     * Builds a TLS context that trusts {@code caCertificate}, or the JVM trust store when it is null, and presents
     * {@code clientCertificate} with {@code clientKey} when they are set.
     *
     * @throws IllegalArgumentException if a property doesn't hold what it should
     */
    static SSLContext sslContext(String caCertificate, String clientCertificate, String clientKey) {
        if ((clientCertificate == null) != (clientKey == null)) {
            throw new IllegalArgumentException(
                clientCertificate == null
                    ? "`clientKey` is set without `clientCertificate`: set both to present a client certificate, or neither"
                    : "`clientCertificate` is set without `clientKey`: set both to present a client certificate, or neither"
            );
        }

        try {
            var sslContext = SSLContext.getInstance("TLS");
            sslContext.init(
                clientCertificate == null ? null : keyManagers(clientCertificate, clientKey),
                caCertificate == null ? null : trustManagers(caCertificate),
                null
            );
            return sslContext;
        } catch (GeneralSecurityException e) {
            throw new IllegalArgumentException("Could not set up TLS for the MongoDB connection: %s".formatted(e.getMessage()), e);
        }
    }

    private static TrustManager[] trustManagers(String caCertificate) throws GeneralSecurityException {
        var certificates = certificates("caCertificate", caCertificate);

        var trustStore = emptyKeyStore(KeyStore.getDefaultType());
        for (var i = 0; i < certificates.size(); i++) {
            trustStore.setCertificateEntry("ca-" + i, certificates.get(i));
        }

        var trustManagerFactory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trustManagerFactory.init(trustStore);
        return trustManagerFactory.getTrustManagers();
    }

    private static KeyManager[] keyManagers(String clientCertificate, String clientKey) throws GeneralSecurityException {
        var chain = certificates("clientCertificate", clientCertificate);
        var privateKey = privateKey(clientKey);
        if (!isKeyPair(privateKey, chain.getFirst().getPublicKey())) {
            throw new IllegalArgumentException(
                "`clientKey` is not the private key of the first certificate in `clientCertificate`: use the key that certificate was issued for, and put the client certificate before its intermediate CA certificates"
            );
        }

        var keyStore = emptyKeyStore("PKCS12");
        try {
            keyStore.setKeyEntry("client", privateKey, KEY_PASSWORD, chain.toArray(Certificate[]::new));
        } catch (KeyStoreException e) {
            throw new IllegalArgumentException(
                "`clientCertificate` is not a valid chain: %s. Put the client certificate first, then its intermediate CA certificates, each one before the CA that signed it"
                    .formatted(e.getMessage()),
                e
            );
        }

        var keyManagerFactory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keyManagerFactory.init(keyStore, KEY_PASSWORD);
        return keyManagerFactory.getKeyManagers();
    }

    /**
     * Java loads a key that doesn't belong to the certificate, and only the server rejects it, so this checks the pair
     * by signing with one and verifying with the other.
     */
    private static boolean isKeyPair(PrivateKey privateKey, PublicKey publicKey) throws GeneralSecurityException {
        if (!privateKey.getAlgorithm().equals(publicKey.getAlgorithm())) {
            return false;
        }

        var data = "kestra".getBytes(StandardCharsets.UTF_8);
        var signature = Signature.getInstance("EC".equals(privateKey.getAlgorithm()) ? "SHA256withECDSA" : "SHA256withRSA");
        signature.initSign(privateKey);
        signature.update(data);
        var signed = signature.sign();

        signature.initVerify(publicKey);
        signature.update(data);
        try {
            return signature.verify(signed);
        } catch (SignatureException e) {
            // keys of different sizes or curves
            return false;
        }
    }

    private static KeyStore emptyKeyStore(String type) throws GeneralSecurityException {
        var keyStore = KeyStore.getInstance(type);
        try {
            keyStore.load(null, null);
        } catch (IOException e) {
            throw new IllegalStateException("Could not create an empty %s key store".formatted(type), e);
        }
        return keyStore;
    }

    private static List<Certificate> certificates(String property, String pem) {
        requireNotBlank(property, pem);
        if (pem.contains("PRIVATE KEY-----")) {
            throw new IllegalArgumentException(
                "`%s` holds a private key: keep only its -----BEGIN CERTIFICATE----- blocks, and set the key of a client certificate in `clientKey`".formatted(property)
            );
        }

        List<Certificate> certificates;
        try {
            certificates = new ArrayList<>(
                CertificateFactory.getInstance("X.509").generateCertificates(new ByteArrayInputStream(pem.getBytes(StandardCharsets.UTF_8)))
            );
        } catch (CertificateException e) {
            throw new IllegalArgumentException(
                "`%s` is not a PEM certificate: %s. Set it to the text of the certificate, from -----BEGIN CERTIFICATE----- to -----END CERTIFICATE-----, not to a file path"
                    .formatted(property, e.getMessage()),
                e
            );
        }

        if (certificates.isEmpty()) {
            throw new IllegalArgumentException(
                "`%s` holds no certificate: set it to the text of the certificate, from -----BEGIN CERTIFICATE----- to -----END CERTIFICATE-----, not to a file path".formatted(property)
            );
        }
        return certificates;
    }

    private static void requireNotBlank(String property, String value) {
        if (value.isBlank()) {
            throw new IllegalArgumentException("`%s` rendered to an empty string: check the secret or expression it's rendered from".formatted(property));
        }
    }

    private static PrivateKey privateKey(String pem) throws GeneralSecurityException {
        requireNotBlank("clientKey", pem);
        if (pem.contains("-----BEGIN ENCRYPTED PRIVATE KEY-----")) {
            throw new IllegalArgumentException(
                "`clientKey` is encrypted: store it unencrypted in a secret, for example with `openssl pkcs8 -topk8 -nocrypt -in key.pem`"
            );
        }

        var matcher = PRIVATE_KEY.matcher(pem);
        if (!matcher.find()) {
            throw new IllegalArgumentException(
                "`clientKey` holds no PKCS #8 private key (-----BEGIN PRIVATE KEY-----): convert it, for example with `openssl pkcs8 -topk8 -nocrypt -in key.pem`"
            );
        }

        byte[] encoded;
        try {
            encoded = Base64.getMimeDecoder().decode(matcher.group(1).strip());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("`clientKey` is not valid PEM: %s. Copy the whole key again".formatted(e.getMessage()), e);
        }

        InvalidKeySpecException cause = null;
        for (var algorithm : List.of("RSA", "EC")) {
            try {
                return KeyFactory.getInstance(algorithm).generatePrivate(new PKCS8EncodedKeySpec(encoded));
            } catch (InvalidKeySpecException e) {
                if (cause == null) {
                    cause = e;
                } else {
                    cause.addSuppressed(e);
                }
            }
        }
        throw new IllegalArgumentException(
            "`clientKey` is damaged, or is not an RSA or EC private key: copy the whole key again, and check that it's the key the client certificate was issued for",
            cause
        );
    }
}
