package io.kestra.plugin.mongodb;

import java.io.StringWriter;
import java.math.BigInteger;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import org.bouncycastle.asn1.ASN1Object;
import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.asn1.x509.BasicConstraints;
import org.bouncycastle.asn1.x509.ExtendedKeyUsage;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.asn1.x509.KeyPurposeId;
import org.bouncycastle.asn1.x509.KeyUsage;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.openssl.jcajce.JcaPEMWriter;
import org.bouncycastle.openssl.jcajce.JcaPKCS8Generator;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;

/**
 * Throwaway certificates for TLS tests, generated at run time so that no private key is committed.
 */
final class TestCertificates {
    private static final AtomicLong SERIAL = new AtomicLong(System.currentTimeMillis());

    record Issued(KeyPair keyPair, X509Certificate certificate) {
        String certificatePem() {
            return pem(certificate);
        }

        /**
         * The unencrypted PKCS #8 key ({@code BEGIN PRIVATE KEY}) that {@code clientKey} takes.
         */
        String keyPem() {
            try {
                return pem(new JcaPKCS8Generator(keyPair.getPrivate(), null).generate());
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }

        /**
         * The legacy PKCS #1 key ({@code BEGIN RSA PRIVATE KEY}) that {@code openssl genrsa} wrote before OpenSSL 3.
         */
        String pkcs1KeyPem() {
            return pem(keyPair.getPrivate());
        }
    }

    private TestCertificates() {
    }

    static Issued ca(String name) {
        var keyPair = keyPair("RSA", 2048);
        var subject = new X500Name("CN=" + name);
        return new Issued(
            keyPair,
            sign(
                subject,
                keyPair,
                subject,
                keyPair.getPrivate(),
                List.of(
                    new Extension(Extension.basicConstraints, true, encoded(new BasicConstraints(true))),
                    new Extension(Extension.keyUsage, true, encoded(new KeyUsage(KeyUsage.keyCertSign | KeyUsage.cRLSign)))
                )
            )
        );
    }

    /**
     * A server certificate valid for each of {@code hosts}, which may be host names or IP addresses.
     */
    static Issued server(Issued ca, List<String> hosts) {
        var names = hosts.stream()
            .map(host -> isIpAddress(host) ? new GeneralName(GeneralName.iPAddress, host) : new GeneralName(GeneralName.dNSName, host))
            .toArray(GeneralName[]::new);
        return leaf(
            ca,
            keyPair("RSA", 2048),
            "CN=" + hosts.getFirst(),
            KeyPurposeId.id_kp_serverAuth,
            new Extension(Extension.subjectAlternativeName, false, encoded(new GeneralNames(names)))
        );
    }

    static Issued client(Issued ca, String name) {
        return leaf(ca, keyPair("RSA", 2048), "CN=" + name, KeyPurposeId.id_kp_clientAuth, null);
    }

    static Issued ecClient(Issued ca, String name) {
        return leaf(ca, keyPair("EC", 256), "CN=" + name, KeyPurposeId.id_kp_clientAuth, null);
    }

    private static Issued leaf(Issued ca, KeyPair keyPair, String subject, KeyPurposeId purpose, Extension extra) {
        var extensions = new ArrayList<>(
            List.of(
                new Extension(Extension.basicConstraints, true, encoded(new BasicConstraints(false))),
                new Extension(Extension.keyUsage, true, encoded(new KeyUsage(KeyUsage.digitalSignature | KeyUsage.keyEncipherment))),
                new Extension(Extension.extendedKeyUsage, false, encoded(new ExtendedKeyUsage(purpose)))
            )
        );
        if (extra != null) {
            extensions.add(extra);
        }
        return new Issued(
            keyPair,
            sign(new X500Name(subject), keyPair, X500Name.getInstance(ca.certificate().getSubjectX500Principal().getEncoded()), ca.keyPair().getPrivate(), extensions)
        );
    }

    private static X509Certificate sign(X500Name subject, KeyPair keyPair, X500Name issuer, PrivateKey issuerKey, List<Extension> extensions) {
        try {
            var now = Instant.now();
            var builder = new JcaX509v3CertificateBuilder(
                issuer,
                BigInteger.valueOf(SERIAL.incrementAndGet()),
                Date.from(now.minus(Duration.ofHours(1))),
                Date.from(now.plus(Duration.ofDays(1))),
                subject,
                keyPair.getPublic()
            );
            for (var extension : extensions) {
                builder.addExtension(extension);
            }
            return new JcaX509CertificateConverter().getCertificate(builder.build(new JcaContentSignerBuilder("SHA256withRSA").build(issuerKey)));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static KeyPair keyPair(String algorithm, int size) {
        try {
            var generator = KeyPairGenerator.getInstance(algorithm);
            generator.initialize(size);
            return generator.generateKeyPair();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static boolean isIpAddress(String host) {
        return host.contains(":") || host.matches("[0-9.]+");
    }

    private static byte[] encoded(ASN1Object object) {
        try {
            return object.getEncoded();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static String pem(Object object) {
        var writer = new StringWriter();
        try (var pemWriter = new JcaPEMWriter(writer)) {
            pemWriter.writeObject(object);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
        return writer.toString();
    }
}
