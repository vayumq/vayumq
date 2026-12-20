// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

// Kafka Java client against three loopback-only VayuMQ brokers and a local JWKS server.
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.security.interfaces.ECPublicKey;
import java.security.interfaces.RSAPublicKey;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import javax.security.auth.callback.Callback;
import javax.security.auth.callback.UnsupportedCallbackException;
import javax.security.auth.login.AppConfigurationEntry;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.security.auth.AuthenticateCallbackHandler;
import org.apache.kafka.common.security.auth.SaslExtensions;
import org.apache.kafka.common.security.auth.SaslExtensionsCallback;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerToken;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerTokenCallback;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

public class OAuthBearer {
    static final String HOST = "127.0.0.1", TOPIC = "oauthbearer-compat";
    static final String ISSUER = "https://issuer.test", AUDIENCE = "kafka-compat";
    static final Duration WAIT = Duration.ofSeconds(45);
    static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);
    static volatile Token loginToken;
    static volatile boolean stopping;

    record Token(String value, String principalName, long lifetimeMs, Long startTimeMs) implements OAuthBearerToken {
        public Set<String> scope() { return Set.of(); }
    }

    public static class Login implements AuthenticateCallbackHandler {
        public void configure(Map<String, ?> config, String mechanism, List<AppConfigurationEntry> entries) {}
        public void close() {}
        public void handle(Callback[] callbacks) throws UnsupportedCallbackException {
            for (var cb : callbacks) {
                if (cb instanceof OAuthBearerTokenCallback token) token.token(loginToken);
                else if (cb instanceof SaslExtensionsCallback extensions)
                    extensions.extensions(new SaslExtensions(Map.of("trace", "compat")));
                else throw new UnsupportedCallbackException(cb);
            }
        }
    }

    static String b64(byte[] bytes) { return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes); }
    static String b64(String string) { return b64(string.getBytes(StandardCharsets.UTF_8)); }

    record SigningKey(String kid, String alg, KeyPair pair) {
        String jwks() {
            if (pair.getPublic() instanceof RSAPublicKey rsa) {
                byte[] modulus = rsa.getModulus().toByteArray();
                if (modulus[0] == 0) modulus = Arrays.copyOfRange(modulus, 1, modulus.length);
                return """
                    {"keys":[{"kid":"%s","alg":"RS256","kty":"RSA","use":"sig","n":"%s","e":"%s"}]}
                    """.formatted(kid, b64(modulus), b64(rsa.getPublicExponent().toByteArray()));
            }
            var p = ((ECPublicKey) pair.getPublic()).getW();
            byte[] x = p.getAffineX().toByteArray(), y = p.getAffineY().toByteArray();
            byte[] x32 = new byte[32], y32 = new byte[32];
            int xLen = Math.min(x.length, 32), yLen = Math.min(y.length, 32);
            System.arraycopy(x, x.length - xLen, x32, 32 - xLen, xLen);
            System.arraycopy(y, y.length - yLen, y32, 32 - yLen, yLen);
            return """
                {"keys":[{"kid":"%s","alg":"ES256","kty":"EC","crv":"P-256","x":"%s","y":"%s"}]}
                """.formatted(kid, b64(x32), b64(y32));
        }

        Token token(String principal, String audience) throws Exception {
            long now = Instant.now().getEpochSecond(), exp = now + 180;
            String header = "{\"alg\":\"%s\",\"kid\":\"%s\"}".formatted(alg, kid);
            String claims = """
                {"iss":"%s","aud":"%s","iat":%d,"exp":%d,"sub":"subject","preferred_username":"%s"}
                """.formatted(ISSUER, audience, now, exp, principal);
            String input = b64(header) + "." + b64(claims);
            var signature = Signature.getInstance(alg.equals("RS256") ? "SHA256withRSA" : "SHA256withECDSAinP1363Format");
            signature.initSign(pair.getPrivate());
            signature.update(input.getBytes(StandardCharsets.UTF_8));
            return new Token(input + "." + b64(signature.sign()), principal, exp * 1000, now * 1000);
        }
    }

    static class Broker {
        final int id, port;
        final Path log, data;
        Process process;

        Broker(int id, int port, Path work) {
            this.id = id;
            this.port = port;
            log = work.resolve("node-" + id + ".log");
            data = work.resolve("data-" + id);
        }

        String address() { return HOST + ":" + port; }

        synchronized void start(Path binary, String peers, String jwks) throws IOException {
            if (stopping) throw new IOException("compatibility test is stopping");
            var command = new ProcessBuilder(binary.toString(), "start", "--listen", "SASL_PLAINTEXT://" + address(),
                "--advertised-host", HOST, "--advertised-port", Integer.toString(port), "--data-dir", data.toString(),
                "--node-id", Integer.toString(id), "--peers", peers, "--auto-leader-rebalance-enable", "false",
                "--authorizer", "--super-users", "User:alice", "--sasl-enabled-mechanisms", "OAUTHBEARER",
                "--oauthbearer-allow-http-jwks", "--oauthbearer-jwks-url", jwks, "--oauthbearer-expected-issuer", ISSUER,
                "--oauthbearer-expected-audience", AUDIENCE, "--oauthbearer-principal-claim", "preferred_username",
                "--connections-max-reauth-ms", "1500");
            command.environment().keySet().removeIf(name -> name.startsWith("VAYUMQ_") || name.startsWith("VAYU_"));
            command.environment().put("RUST_LOG", "info,vayu::auth=debug,openraft=warn");
            process = command.redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile())).start();
        }

        void ready() throws Exception {
            long deadline = System.nanoTime() + WAIT.toNanos();
            while (System.nanoTime() < deadline && process.isAlive()) {
                try (var socket = new Socket()) {
                    socket.connect(new InetSocketAddress(HOST, port), 200);
                    return;
                } catch (IOException retry) {
                    Thread.sleep(100);
                }
            }
            throw new AssertionError("node " + id + " did not start");
        }

        synchronized void kill() {
            if (process != null) process.destroyForcibly().onExit().join();
            process = null;
        }
    }

    static Properties properties(String addresses) {
        var props = new Properties();
        props.put("bootstrap.servers", addresses);
        props.put("security.protocol", "SASL_PLAINTEXT");
        props.put("sasl.mechanism", "OAUTHBEARER");
        props.put("sasl.jaas.config", "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required;");
        props.put("sasl.login.callback.handler.class", Login.class.getName());
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());
        props.put("request.timeout.ms", "10000");
        props.put("default.api.timeout.ms", "30000");
        props.put("delivery.timeout.ms", "30000");
        props.put("max.block.ms", "30000");
        props.put("auto.offset.reset", "earliest");
        props.put("enable.auto.commit", "false");
        return props;
    }

    static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    static int waitForLeader(Admin admin, int previous, int isr) throws Exception {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            var desc = admin.describeTopics(List.of(TOPIC)).allTopicNames().get(15, TimeUnit.SECONDS).get(TOPIC);
            var partition = desc.partitions().getFirst();
            if (partition.leader() != null && partition.leader().id() >= 0 && partition.leader().id() != previous
                    && partition.isr().size() == isr) return partition.leader().id();
            Thread.sleep(100);
        }
        throw new AssertionError(TOPIC + " partition 0 did not reach ISR " + isr + " with a new leader (previous=" + previous + ")");
    }

    static void send(KafkaProducer<String, String> producer, int index) throws Exception {
        var ack = producer.send(new ProducerRecord<>(TOPIC, 0, null, "v-" + index)).get(30, TimeUnit.SECONDS);
        require(ack.offset() == index, TOPIC + " partition 0 unexpected acknowledged offset " + ack.offset());
    }

    static void checkRecords(String addresses, int count) {
        try (var consumer = new KafkaConsumer<String, String>(properties(addresses))) {
            consumer.assign(List.of(PARTITION));
            consumer.seekToBeginning(List.of(PARTITION));
            int fetched = 0;
            long deadline = System.nanoTime() + WAIT.toNanos();
            while (fetched < count && System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(500))) {
                    require(record.offset() == fetched && record.value().equals("v-" + fetched),
                        TOPIC + " partition 0 unexpected record at offset " + record.offset());
                    fetched++;
                }
            }
            require(fetched == count, TOPIC + " partition 0 fetched " + fetched + "/" + count + " records");
            long end = consumer.endOffsets(List.of(PARTITION)).get(PARTITION);
            require(end == count, TOPIC + " partition 0 unexpected end offset " + end);
        }
    }

    public static void main(String[] args) throws Exception {
        var rsa = KeyPairGenerator.getInstance("RSA");
        rsa.initialize(2048);
        var ec = KeyPairGenerator.getInstance("EC");
        ec.initialize(new java.security.spec.ECGenParameterSpec("secp256r1"));
        var first = new SigningKey("rsa", "RS256", rsa.generateKeyPair());
        var rotated = new SigningKey("ec", "ES256", ec.generateKeyPair());
        var published = new AtomicReference<>(first.jwks());
        var requests = new AtomicInteger();
        var http = HttpServer.create(new InetSocketAddress(HOST, 0), 0);
        http.createContext("/jwks", exchange -> {
            try (exchange) {
                byte[] body = published.get().getBytes(StandardCharsets.UTF_8);
                requests.incrementAndGet();
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            }
        });
        http.start();
        Path binary = Path.of(args[0]).toAbsolutePath(), work = Path.of(args[1]);
        var brokers = new ArrayList<Broker>();
        Thread shutdown = new Thread(() -> {
            stopping = true;
            brokers.forEach(Broker::kill);
        });
        Runtime.getRuntime().addShutdownHook(shutdown);
        try {
            var sockets = new ArrayList<ServerSocket>();
            var peers = new StringJoiner(",");
            try {
                for (int id = 1; id <= 3; id++) {
                    var client = new ServerSocket(0, 1, java.net.InetAddress.getByName(HOST));
                    sockets.add(client);
                    var internal = new ServerSocket(0, 1, java.net.InetAddress.getByName(HOST));
                    sockets.add(internal);
                    brokers.add(new Broker(id, client.getLocalPort(), work));
                    peers.add(id + "@" + HOST + ":" + internal.getLocalPort());
                }
            } finally {
                for (var socket : sockets) socket.close();
            }
            String addresses = brokers.stream().map(Broker::address).collect(Collectors.joining(","));
            String jwks = "http://" + HOST + ":" + http.getAddress().getPort() + "/jwks";
            for (var broker : brokers) broker.start(binary, peers.toString(), jwks);
            for (var broker : brokers) broker.ready();
            loginToken = first.token("alice", AUDIENCE);
            try (var admin = Admin.create(properties(addresses)); var producer = new KafkaProducer<String, String>(properties(addresses))) {
                admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 3)
                    .configs(Map.of("min.insync.replicas", "2")))).all().get(30, TimeUnit.SECONDS);
                waitForLeader(admin, -1, 3);
                for (int i = 0; i < 4; i++) {
                    send(producer, i);
                    Thread.sleep(550);
                }
            }
            boolean reauthenticated = false;
            for (var broker : brokers) {
                reauthenticated |= Files.readAllLines(broker.log).stream().anyMatch(line ->
                    line.contains("SASL authentication completed") && line.contains("principal=\"User:alice\"")
                        && line.contains("phase=re-authentication"));
            }
            require(reauthenticated, "User:alice did not re-authenticate on an existing connection");
            System.out.println("RESULT rs256-reauth PASS User:alice created the topic and re-authenticated while producing");

            loginToken = first.token("alice", "wrong-audience");
            try (var admin = Admin.create(properties(brokers.getFirst().address()))) {
                admin.describeCluster().nodes().get(15, TimeUnit.SECONDS);
                throw new AssertionError("wrong audience was accepted");
            } catch (ExecutionException e) {
                require(e.getCause() instanceof SaslAuthenticationException && e.getCause().getMessage().contains("{\"status\":\"invalid_token\"}"), e.toString());
            }
            loginToken = first.token("bob", AUDIENCE);
            try (var admin = Admin.create(properties(addresses))) {
                admin.createTopics(List.of(new NewTopic("denied", 1, (short) 1))).all().get(15, TimeUnit.SECONDS);
                throw new AssertionError("User:bob was authorized to create a topic");
            } catch (ExecutionException e) {
                require(e.getCause() instanceof TopicAuthorizationException, e.toString());
            }
            System.out.println("RESULT invalid-token-and-acl PASS invalid_token and per-principal ACLs");

            int beforeRotate = requests.get();
            published.set(rotated.jwks());
            loginToken = rotated.token("alice", AUDIENCE);
            try (var admin = Admin.create(properties(addresses)); var producer = new KafkaProducer<String, String>(properties(addresses))) {
                int leader = waitForLeader(admin, -1, 3);
                require(requests.get() > beforeRotate, "new ES256 kid did not refresh JWKS");
                send(producer, 4);
                var victim = brokers.get(leader - 1);
                victim.kill();
                int elected = waitForLeader(admin, leader, 2);
                send(producer, 5);
                victim.start(binary, peers.toString(), jwks);
                victim.ready();
                waitForLeader(admin, -1, 3);
                try (var restarted = Admin.create(properties(victim.address()))) {
                    require(!restarted.describeCluster().nodes().get(15, TimeUnit.SECONDS).isEmpty(), "restarted node metadata is empty");
                }
                checkRecords(addresses, 6);
                System.out.printf("RESULT es256-failover PASS %s partition 0 moved from node %d to %d, offsets 0-5 read after restart%n", TOPIC, leader, elected);
            }
        } finally {
            http.stop(0);
            brokers.forEach(Broker::kill);
            Runtime.getRuntime().removeShutdownHook(shutdown);
        }
    }
}
