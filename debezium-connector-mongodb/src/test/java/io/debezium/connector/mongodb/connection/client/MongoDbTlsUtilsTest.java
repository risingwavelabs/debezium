/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mongodb.connection.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.Properties;

import org.bouncycastle.asn1.pkcs.PrivateKeyInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.debezium.config.Configuration;
import io.debezium.connector.mongodb.MongoDbConnectorConfig;

public class MongoDbTlsUtilsTest {

    private static final String TEST_CERTIFICATE = """
            -----BEGIN CERTIFICATE-----
            MIIDKzCCAhOgAwIBAgIUasoPCQmxVsB1pHcu26t1oFXqPwMwDQYJKoZIhvcNAQEL
            BQAwJTEjMCEGA1UEAwwaUmlzaW5nV2F2ZSBNb25nb0RCIFRlc3QgQ0EwHhcNMjYw
            ODE4MTAxMTIzWhcNMjYwODE5MTAxMTIzWjAlMSMwIQYDVQQDDBpSaXNpbmdXYXZl
            IE1vbmdvREIgVGVzdCBDQTCCASIwDQYJKoZIhvcNAQEBBQADggEPADCCAQoCggEB
            AK4WHBdiDKGN+g9VNPT+Q6saCT2273vsBU9y55JybUQac5Yk6rRJMFgBL5L6hr18
            QuYUgTtr7PhCvuzHhnMkIiLxYMKOdwoIPqmi7tvPDhJPcQZV4DOL2HreqQkMAA6o
            6TMUSnF8CBsvFr0mmiJ6IVyt/4wD+ec+7XczaPA+FDzmnj5wLdZ1/OkYxNiVri1g
            NnG41U8iKvpDp1QzV8fHgko3+qXgXvuFG+kLa4HoPGauuOdfUXMpnEHEfBYfljzM
            ayMOTtiYlbMLjvo9CFhegpTB/rtENVUYr8hx+CsJ1Z/iOOJrtWL0OPnz4nzCbpC7
            OMXudPuJM5qYWGaMV8fxz1cCAwEAAaNTMFEwHQYDVR0OBBYEFNg2m6oK6npxoFd7
            5sHMQpdApv1NMB8GA1UdIwQYMBaAFNg2m6oK6npxoFd75sHMQpdApv1NMA8GA1Ud
            EwEB/wQFMAMBAf8wDQYJKoZIhvcNAQELBQADggEBABwehLFu4Che+Rh0gLuSQg/W
            0o0wQuf6li8jgsAHn9sBUVnl/hS86GhvmXQoBD3UWELclFqCAwPtASXj+3182BEa
            Pd4AG+GHOPF0DDkPJgBalcLgoNHAaDqrTeThaYLAU9vwQGYHPVv19LzEKsPdLIJt
            hJiSERZb9FtZ4pLU8jUkve8WXhyXYgQWnm2uC9f23+OcNLk+ebHPUs0I+/AMCPL5
            h2ep7a9OdjDVWYY1a9dwW279FUBZQUgeZy6fk8LQEOjsY9bmX63ZEV2GESbfoZaQ
            JoXqq9NyqHZofzVRtqCKMu8Kvmcj3CTLib1Sd9azOhNPTOahXfpbwiiftwZIO2I=
            -----END CERTIFICATE-----
            """;

    @TempDir
    Path temporaryFolder;

    @Test
    public void extractsTlsFilesAndPreservesOtherUriOptions() {
        String connectionString = "mongodb://localhost/?tls=true&tlsCAFile=%2Fetc%2Fmongo+certs%2Fca.pem"
                + "&tlsCertificateKeyFile=%2Fetc%2Fmongo+certs%2Fclient.pem&replicaSet=rs0";

        var tlsFiles = MongoDbTlsUtils.tlsFiles(connectionString);

        assertEquals(Path.of("/etc/mongo certs/ca.pem"), tlsFiles.caFile().orElseThrow());
        assertEquals(Path.of("/etc/mongo certs/client.pem"), tlsFiles.certificateKeyFile().orElseThrow());
        assertEquals(
                "mongodb://localhost/?tls=true&replicaSet=rs0",
                MongoDbTlsUtils.withoutTlsFileOptions(connectionString));
    }

    @Test
    public void parsesMongoDbQueryDelimitersBeforeDecoding() {
        String connectionString = "mongodb://localhost/?tlsCAFile=%2Fetc%2Fmongo%2Fca%3Bprod.pem;replicaSet=rs0";

        var tlsFiles = MongoDbTlsUtils.tlsFiles(connectionString);

        assertEquals(Path.of("/etc/mongo/ca;prod.pem"), tlsFiles.caFile().orElseThrow());
        assertEquals(
                "mongodb://localhost/?replicaSet=rs0",
                MongoDbTlsUtils.withoutTlsFileOptions(connectionString));
    }

    @Test
    public void splitsRawQueryLikeMongoDbConnectionString() {
        assertEquals(
                List.of("tls=true", "tlsCAFile=%2Ftmp%2Fca%3Bprod.pem", "appName=rising=wave"),
                MongoDbTlsUtils.splitQueryOptions(
                        "tls=true&&tlsCAFile=%2Ftmp%2Fca%3Bprod.pem;appName=rising=wave;" + ";"));
    }

    @Test
    public void handlesCaseInsensitiveTlsFileOptionsAndFragments() {
        String connectionString = "mongodb://localhost/?TLSCAFILE=%2Fetc%2Fmongo%2Fca.pem"
                + "&appName=risingwave&TlsCertificateKeyFile=%2Fetc%2Fmongo%2Fclient.pem"
                + "#fragment";

        var tlsFiles = MongoDbTlsUtils.tlsFiles(connectionString);

        assertEquals(Path.of("/etc/mongo/ca.pem"), tlsFiles.caFile().orElseThrow());
        assertEquals(Path.of("/etc/mongo/client.pem"), tlsFiles.certificateKeyFile().orElseThrow());
        assertEquals(
                "mongodb://localhost/?appName=risingwave#fragment",
                MongoDbTlsUtils.withoutTlsFileOptions(connectionString));
    }

    @Test
    public void rejectsDuplicateTlsFileOptions() {
        var error = assertThrows(
                IllegalArgumentException.class,
                () -> MongoDbTlsUtils.tlsFiles(
                        "mongodb://localhost/?tlsCAFile=%2Fca.pem&TLSCAFILE=%2Fother-ca.pem"));

        assertTrue(error.getMessage().contains("must not be specified more than once"));
    }

    @Test
    public void rejectsEmptyTlsFileOptions() {
        var error = assertThrows(
                IllegalArgumentException.class,
                () -> MongoDbTlsUtils.tlsFiles("mongodb://localhost/?tlsCertificateKeyFile="));

        assertTrue(error.getMessage().contains("must not be empty"));
    }

    @Test
    public void rejectsInvalidPercentEncoding() {
        var error = assertThrows(
                IllegalArgumentException.class,
                () -> MongoDbTlsUtils.tlsFiles("mongodb://localhost/?tlsCAFile=%ZZ"));

        assertTrue(error.getMessage().contains("Invalid percent-encoding"));
    }

    @Test
    public void clientFactoryConsumesPemOptionsDirectlyFromConnectionString() throws Exception {
        Path caFile = Files.createFile(temporaryFolder.resolve("factory-ca.pem"));
        Files.writeString(caFile, TEST_CERTIFICATE);
        var config = Configuration.create()
                .with(
                        MongoDbConnectorConfig.CONNECTION_STRING,
                        "mongodb://localhost/?replicaSet=rs0&tlsCAFile=" + caFile)
                .build();

        var settings = new DefaultMongoDbClientFactory(config).getMongoClientSettings();

        assertTrue(settings.getSslSettings().isEnabled());
        assertNotNull(settings.getSslSettings().getContext());
    }

    @Test
    public void createsSslContextFromCertificatePem() throws Exception {
        Path caFile = Files.createFile(temporaryFolder.resolve("ca.pem"));
        Files.writeString(caFile, TEST_CERTIFICATE);

        var sslContext = MongoDbTlsUtils.createTlsSslContext(
                "mongodb://localhost/?tls=true",
                new MongoDbTlsUtils.TlsFiles(Optional.of(caFile), Optional.empty()));

        assertNotNull(sslContext.getSocketFactory());
    }

    @Test
    public void createsSslContextFromConnectionStringPem() throws Exception {
        Path caFile = writeCaPem("connection-string-ca.pem");

        var sslContext = MongoDbTlsUtils.createTlsSslContext("mongodb://localhost/?tlsCAFile=" + caFile)
                .orElseThrow();

        assertNotNull(sslContext.getSocketFactory());
        assertTrue(sslContext.getProtocol().startsWith("TLS"));
    }

    @Test
    public void rejectsMalformedPem() throws Exception {
        Path caFile = Files.createFile(temporaryFolder.resolve("malformed-ca.pem"));
        Files.writeString(
                caFile,
                "-----BEGIN CERTIFICATE-----\nnot-base64!\n-----END CERTIFICATE-----\n");

        var error = assertThrows(
                IllegalArgumentException.class,
                () -> MongoDbTlsUtils.createTlsSslContext(
                        "mongodb://localhost/?tls=true",
                        new MongoDbTlsUtils.TlsFiles(Optional.of(caFile), Optional.empty())));

        assertTrue(error.getCause().getMessage().contains("Invalid PEM content"));
    }

    @Test
    public void createsSslContextFromPkcs8PrivateKey() throws Exception {
        var keyPair = KeyPairGenerator.getInstance("RSA").generateKeyPair();
        Path clientPem = writeClientPem("client-pkcs8.pem", "PRIVATE KEY", keyPair.getPrivate().getEncoded());

        assertClientPemCreatesSslContext(clientPem);
    }

    @Test
    public void createsSslContextFromPkcs1RsaPrivateKey() throws Exception {
        var keyPair = KeyPairGenerator.getInstance("RSA").generateKeyPair();
        var privateKeyInfo = PrivateKeyInfo.getInstance(keyPair.getPrivate().getEncoded());
        byte[] pkcs1 = privateKeyInfo.parsePrivateKey().toASN1Primitive().getEncoded();
        Path clientPem = writeClientPem("client-pkcs1.pem", "RSA PRIVATE KEY", pkcs1);

        assertClientPemCreatesSslContext(clientPem);
    }

    @Test
    public void combinesPemTrustWithDebeziumKeyStore() throws Exception {
        Path caFile = writeCaPem("ca.pem");
        Path keyStore = writeKeyStore("client.p12");

        var managers = MongoDbTlsUtils.createTlsManagers(
                new MongoDbTlsUtils.TlsFiles(Optional.of(caFile), Optional.empty()),
                connectorConfig(keyStore, null));

        assertNotNull(managers.keyManagers());
        assertNotNull(managers.trustManagers());
    }

    @Test
    public void combinesPemKeyWithDebeziumTrustStore() throws Exception {
        Path clientPem = writeClientPem("client.pem");
        Path trustStore = writeTrustStore("trust.p12");

        var managers = MongoDbTlsUtils.createTlsManagers(
                new MongoDbTlsUtils.TlsFiles(Optional.empty(), Optional.of(clientPem)),
                connectorConfig(null, trustStore));

        assertNotNull(managers.keyManagers());
        assertNotNull(managers.trustManagers());
    }

    @Test
    public void rejectsPemAndDebeziumKeyStoreForSameManagerSide() throws Exception {
        Path clientPem = writeClientPem("client.pem");
        Path keyStore = writeKeyStore("client.p12");
        var connectorConfig = connectorConfig(keyStore, null);

        var error = assertThrows(
                IllegalArgumentException.class,
                () -> MongoDbTlsUtils.createTlsManagers(
                        new MongoDbTlsUtils.TlsFiles(Optional.empty(), Optional.of(clientPem)),
                        connectorConfig));

        assertTrue(error.getMessage().contains("both tlsCertificateKeyFile"));
    }

    @Test
    public void rejectsPemAndDebeziumTrustStoreForSameManagerSide() throws Exception {
        Path caFile = writeCaPem("ca.pem");
        Path trustStore = writeTrustStore("trust.p12");
        var connectorConfig = connectorConfig(null, trustStore);

        var error = assertThrows(
                IllegalArgumentException.class,
                () -> MongoDbTlsUtils.createTlsManagers(
                        new MongoDbTlsUtils.TlsFiles(Optional.of(caFile), Optional.empty()),
                        connectorConfig));

        assertTrue(error.getMessage().contains("both tlsCAFile"));
    }

    @Test
    public void rejectsTlsCaFileWhenTlsIsDisabled() throws Exception {
        Path caFile = writeCaPem("ca.pem");

        var error = assertThrows(
                IllegalArgumentException.class,
                () -> MongoDbTlsUtils.createTlsSslContext("mongodb://localhost/?tls=false&tlsCAFile=" + caFile));

        assertTrue(error.getMessage().contains("TLS is disabled"));
    }

    @Test
    public void rejectsClientCertificatePemWithoutPrivateKey() throws Exception {
        Path certificateKeyFile = writeCaPem("client.pem");

        var error = assertThrows(
                IllegalArgumentException.class,
                () -> MongoDbTlsUtils.createTlsSslContext(
                        "mongodb://localhost/?tlsCertificateKeyFile=" + certificateKeyFile));

        assertTrue(error.getMessage().contains("private key"));
    }

    private void assertClientPemCreatesSslContext(Path clientPem) {
        var sslContext = MongoDbTlsUtils.createTlsSslContext(
                "mongodb://localhost/?tls=true",
                new MongoDbTlsUtils.TlsFiles(Optional.empty(), Optional.of(clientPem)));

        assertNotNull(sslContext.getSocketFactory());
    }

    private Path writeCaPem(String fileName) throws Exception {
        Path path = Files.createFile(temporaryFolder.resolve(fileName));
        Files.writeString(path, TEST_CERTIFICATE);
        return path;
    }

    private Path writeClientPem(String fileName) throws Exception {
        var keyPair = KeyPairGenerator.getInstance("RSA").generateKeyPair();
        return writeClientPem(fileName, "PRIVATE KEY", keyPair.getPrivate().getEncoded());
    }

    private Path writeClientPem(String fileName, String keyLabel, byte[] key) throws Exception {
        String privateKey = Base64.getMimeEncoder(64, new byte[]{ '\n' }).encodeToString(key);
        Path path = Files.createFile(temporaryFolder.resolve(fileName));
        Files.writeString(
                path,
                TEST_CERTIFICATE
                        + "\n-----BEGIN " + keyLabel + "-----\n"
                        + privateKey
                        + "\n-----END " + keyLabel + "-----\n");
        return path;
    }

    private Path writeKeyStore(String fileName) throws Exception {
        char[] password = "password".toCharArray();
        var keyPair = KeyPairGenerator.getInstance("RSA").generateKeyPair();
        KeyStore keyStore = KeyStore.getInstance("PKCS12");
        keyStore.load(null, password);
        keyStore.setKeyEntry("client", keyPair.getPrivate(), password, new Certificate[]{ testCertificate() });
        Path path = Files.createFile(temporaryFolder.resolve(fileName));
        try (var output = Files.newOutputStream(path)) {
            keyStore.store(output, password);
        }
        return path;
    }

    private Path writeTrustStore(String fileName) throws Exception {
        char[] password = "password".toCharArray();
        KeyStore trustStore = KeyStore.getInstance("PKCS12");
        trustStore.load(null, password);
        trustStore.setCertificateEntry("ca", testCertificate());
        Path path = Files.createFile(temporaryFolder.resolve(fileName));
        try (var output = Files.newOutputStream(path)) {
            trustStore.store(output, password);
        }
        return path;
    }

    private Certificate testCertificate() throws Exception {
        return CertificateFactory.getInstance("X.509")
                .generateCertificate(new ByteArrayInputStream(TEST_CERTIFICATE.getBytes(StandardCharsets.US_ASCII)));
    }

    private MongoDbConnectorConfig connectorConfig(Path keyStore, Path trustStore) {
        var properties = new Properties();
        properties.setProperty("mongodb.connection.string", "mongodb://localhost/?tls=true");
        properties.setProperty("mongodb.ssl.enabled", "true");
        if (keyStore != null) {
            properties.setProperty("mongodb.ssl.keystore", keyStore.toString());
            properties.setProperty("mongodb.ssl.keystore.password", "password");
            properties.setProperty("mongodb.ssl.keystore.type", "PKCS12");
        }
        if (trustStore != null) {
            properties.setProperty("mongodb.ssl.truststore", trustStore.toString());
            properties.setProperty("mongodb.ssl.truststore.password", "password");
            properties.setProperty("mongodb.ssl.truststore.type", "PKCS12");
        }
        return new MongoDbConnectorConfig(Configuration.from(properties));
    }
}
