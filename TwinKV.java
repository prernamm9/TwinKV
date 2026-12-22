import com.sun.net.httpserver.*;
import java.io.*;
import java.net.*;
import java.net.http.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.zip.CRC32;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.nio.file.StandardOpenOption.*;

/** Local, single-writer key-value store. Revision numbers start at one. */
public final class TwinKV {
    static final int LIMIT = 65536;
    record Value(int revision, byte[] bytes) {}

    static String checksum(String body) {
        CRC32 crc = new CRC32();
        crc.update(body.getBytes(US_ASCII));
        return Long.toHexString(crc.getValue());
    }

    static final class Journal {
        private final Map<String, Value> latest = new HashMap<>();
        private final List<String> entries = new ArrayList<>();
        private final FileChannel file;
        private boolean failed;

        Journal(Path path) throws IOException {
            file = FileChannel.open(path, CREATE, READ, WRITE);
            if (file.tryLock() == null) throw new IOException("Journal already in use");
            // A missing newline means the last append never completed.
            byte[] data = Files.readAllBytes(path);
            int start = 0;
            for (int i = 0; i < data.length; i++) {
                if (data[i] == '\n') {
                    apply(new String(data, start, i - start, US_ASCII), false);
                    start = i + 1;
                }
            }
            file.truncate(start);
            file.position(start);
        }

        synchronized Value get(String key) { return latest.get(key); }
        synchronized int size() { return entries.size(); }

        synchronized String batch(int offset) {
            if (offset < 0 || offset > size()) return null;
            StringBuilder result = new StringBuilder();
            for (int i = offset; i < Math.min(size(), offset + 32); i++)
                result.append(entries.get(i)).append('\n');
            return result.toString();
        }

        // Keep the precondition and durable write in the same critical section.
        synchronized int put(String key, byte[] bytes, boolean createOnly) throws IOException {
            if (createOnly && latest.containsKey(key)) return 0;
            String body = (size() + 1) + " " + key + " " + Base64.getEncoder().encodeToString(bytes);
            apply(body + " " + checksum(body), true);
            return size();
        }

        synchronized void apply(String line, boolean persist) throws IOException {
            String[] f = line.split(" ", -1);
            if (f.length != 4 || !f[0].equals(Integer.toString(size() + 1))
                    || !f[1].matches("[a-zA-Z0-9_-]{1,64}")
                    || !checksum(line.substring(0, line.lastIndexOf(' '))).equals(f[3]))
                throw new IOException("Invalid journal entry at revision " + (size() + 1));
            byte[] bytes = Base64.getDecoder().decode(f[2]);
            if (bytes.length > LIMIT) throw new IOException("Value too large");
            if (persist) {
                if (failed) throw new IOException("Restart required after journal failure");
                ByteBuffer buf = ByteBuffer.wrap((line + "\n").getBytes(US_ASCII));
                try {
                    while (buf.hasRemaining()) file.write(buf);
                    file.force(true);
                } catch (IOException e) {
                    failed = true; // Never append after a potentially torn record.
                    throw e;
                }
            }
            entries.add(line);
            latest.put(f[1], new Value(size(), bytes));
        }
    }

    static void reply(HttpExchange x, int status, String text) throws IOException {
        x.getResponseHeaders().set("Content-Type", "text/plain");
        send(x, status, text.getBytes(US_ASCII));
    }

    static void send(HttpExchange x, int status, byte[] data) throws IOException {
        x.sendResponseHeaders(status, data.length);
        x.getResponseBody().write(data);
    }

    static void handle(HttpExchange x, Journal db, boolean replica) throws IOException {
        String path = x.getRequestURI().getRawPath();
        String method = x.getRequestMethod();
        if (method.equals("GET") && path.equals("/revision")) {
            reply(x, 200, db.size() + "\n");
        } else if (method.equals("GET") && path.matches("/changes/[0-9]{1,9}")) {
            String batch = db.batch(Integer.parseInt(path.substring(9)));
            if (batch == null) reply(x, 409, "Cursor ahead of source\n");
            else reply(x, 200, batch);
        } else if (!path.matches("/kv/[a-zA-Z0-9_-]{1,64}")) {
            reply(x, 404, "Unknown path\n");
        } else if (method.equals("GET")) {
            Value value = db.get(path.substring(4));
            if (value == null) reply(x, 404, "Missing key\n");
            else {
                x.getResponseHeaders().set("X-Revision", Integer.toString(value.revision()));
                send(x, 200, value.bytes());
            }
        } else if (!method.equals("PUT") || replica) {
            x.getResponseHeaders().set("Allow", replica ? "GET" : "GET, PUT");
            reply(x, 405, "Write to the primary using PUT\n");
        } else {
            String condition = x.getRequestHeaders().getFirst("If-None-Match");
            if (condition != null && !condition.equals("*")) {
                reply(x, 400, "Only If-None-Match: * is supported\n");
                return;
            }
            byte[] data = x.getRequestBody().readNBytes(LIMIT + 1);
            if (data.length > LIMIT) {
                reply(x, 413, "Maximum value size is 64 KiB\n");
                return;
            }
            int rev;
            try {
                rev = db.put(path.substring(4), data, condition != null);
            } catch (IOException e) {
                System.err.println(e);
                reply(x, 503, "Journal unavailable. Check state before retrying.\n");
                return;
            }
            if (rev == 0) reply(x, 412, "Key already exists\n");
            else reply(x, 200, rev + "\n");
        }
    }

    static void follow(Journal db, int port) throws InterruptedException {
        try (HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build()) {
            boolean offline = false;
            while (true) {
                URI uri = URI.create("http://127.0.0.1:" + port + "/changes/" + db.size());
                var request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(3)).build();
                try {
                    var response = client.send(request, HttpResponse.BodyHandlers.ofString(US_ASCII));
                    if (response.statusCode() != 200) throw new IOException("HTTP " + response.statusCode());
                    if (offline) System.err.println("Source reachable again");
                    offline = false;
                    for (String line : response.body().lines().toList()) db.apply(line, true);
                } catch (IOException | IllegalArgumentException e) {
                    if (!offline) System.err.println("Replication paused: " + e);
                    offline = true;
                }
                Thread.sleep(offline ? 1000 : 150);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2 && args.length != 3)
            throw new IllegalArgumentException("TwinKV PORT JOURNAL [PRIMARY_PORT]");
        boolean replica = args.length == 3;
        int port = Integer.parseInt(args[0]);
        int source = replica ? Integer.parseInt(args[2]) : 0;
        if (replica && (source == port || source < 1 || source > 65535))
            throw new IllegalArgumentException("Invalid primary port");
        Journal db = new Journal(Path.of(args[1]));
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 128);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/", x -> {
            try (x) { handle(x, db, replica); }
        });
        server.start();
        System.out.println("Listening on " + server.getAddress() + " at revision " + db.size());
        if (replica) follow(db, source);
    }
}
