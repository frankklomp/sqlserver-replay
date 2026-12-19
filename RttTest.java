import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Arrays;

/**
 * Statement round-trip time on one open JDBC connection, the way a pooled Payara
 * connection works: connect once, warm up, then time small statements one by one.
 *
 * Uses the Microsoft JDBC driver (the same jar Payara uses). Java 11+ runs it
 * directly from source:
 *
 *   RTT_PASSWORD='...' java -cp mssql-jdbc-<version>.jar RttTest.java \
 *       "jdbc:sqlserver://10.0.1.129:1433;encrypt=false" <login> [count] [pause-ms]
 *
 * Without RTT_PASSWORD the password is asked for (not echoed). Only SELECTs are run.
 */
public class RttTest {
    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("usage: java -cp mssql-jdbc.jar RttTest.java <jdbc-url> <login> [count=2000] [pause-ms=5]");
            System.exit(2);
        }
        String url = args[0], user = args[1];
        int count = args.length > 2 ? Integer.parseInt(args[2]) : 2000;
        int pauseMs = args.length > 3 ? Integer.parseInt(args[3]) : 5;
        String password = System.getenv("RTT_PASSWORD");
        if (password == null) {
            if (System.console() == null) throw new IllegalStateException("set RTT_PASSWORD or run interactively");
            password = new String(System.console().readPassword("password for %s: ", user));
        }

        try (Connection c = DriverManager.getConnection(url, user, password)) {
            System.out.printf("connected to %s as %s, %d samples per test, %d ms pause%n", url, user, count, pauseMs);
            try (Statement s = c.createStatement()) {
                report("SELECT 1 (plain)", run(count, pauseMs, () -> {
                    try (ResultSet r = s.executeQuery("SELECT 1")) { r.next(); }
                }));
            }
            try (PreparedStatement p = c.prepareStatement("SELECT ? AS v")) {
                int[] i = {0};
                report("SELECT ? (prepared)", run(count, pauseMs, () -> {
                    p.setInt(1, i[0]++);
                    try (ResultSet r = p.executeQuery()) { r.next(); }
                }));
            }
        }
    }

    interface Call { void run() throws Exception; }

    // Samples slower than RTT_OUTLIER_MS (default 20) are printed with a UTC timestamp,
    // so they can be matched with node and container metrics.
    static final double OUTLIER_MS = Double.parseDouble(System.getenv().getOrDefault("RTT_OUTLIER_MS", "20"));

    static double[] run(int count, int pauseMs, Call call) throws Exception {
        for (int i = 0; i < 100; i++) call.run();  // warm up: plan cache, JIT, TCP window
        double[] ms = new double[count];
        for (int i = 0; i < count; i++) {
            long t = System.nanoTime();
            call.run();
            ms[i] = (System.nanoTime() - t) / 1e6;
            if (ms[i] > OUTLIER_MS) {
                System.out.printf("  outlier %s  sample %d  %.3f ms%n", java.time.Instant.now(), i, ms[i]);
            }
            if (pauseMs > 0) Thread.sleep(pauseMs);
        }
        return ms;
    }

    static void report(String name, double[] ms) {
        Arrays.sort(ms);
        double avg = Arrays.stream(ms).average().orElse(Double.NaN);
        System.out.printf("%-20s min %7.3f  med %7.3f  avg %7.3f  p95 %7.3f  p99 %7.3f  max %8.3f  (ms)%n",
                name, ms[0], pct(ms, .50), avg, pct(ms, .95), pct(ms, .99), ms[ms.length - 1]);
    }

    static double pct(double[] sorted, double q) {
        return sorted[Math.min(sorted.length - 1, (int) (q * sorted.length))];
    }
}
