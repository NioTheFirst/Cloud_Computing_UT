package edu.utexas.cs.cs378;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * Single-node MapReduce-style processor for the NYC Taxi dataset.
 *
 * Usage:
 *   javac SingleNodeTaxiMR.java
 *   java SingleNodeTaxiMR <input1.csv|input1.csv.bz2> [<input2.csv|input2.csv.bz2>] [--write]
 *
 * Behavior:
 * - Accepts one or two input paths. If a path ends with .bz2, checks if the corresponding .csv
 *   (same base name without .bz2) already exists. If not, attempts to decompress using the system
 *   'bzip2' utility (command: bzip2 -dk <file>). If decompression fails, prints an instruction
 *   to install 'bzip2' or to decompress manually.
 * - Streams the CSV(s) line-by-line, skipping dirty/bad records.
 * - Task 1: For each pickup hour (0..23), aggregates (totalEarnings, rideCount) where earnings
 *   is the 'total amount' column. **Rows are filtered out** if `total amount` < 5 or > 300, or if `trip time in secs` ≤ 0,
 *   or if any required field is missing/invalid (e.g., non-numeric where a float is required, empty where a string is required).
 *   Prints the Top 3 hours by (TotalEarnings / RideCount).
 * - Task 2: For each driver (hack_license column), computes average earnings per minute using the same
 *   row-level filter as Task 1, then computes sum(total)/sum(tripSecs/60). Prints the Top 10 drivers.
 *   sum(totalAmount) / (sum(tripTimeSecs) / 60.0). Prints the Top 10 drivers.
 * - If --write is provided, also writes results to task1_top3_hours.txt and task2_top10_drivers.txt.
 */
public class SingleNodeTaxiMR {

    // Column indices (0-based) per assignment table
    private static final int IDX_MEDALLION = 0;
    private static final int IDX_HACK_LICENSE = 1; // Driver ID
    private static final int IDX_PICKUP_DATETIME = 2; // may be date or date+time
    private static final int IDX_DROPOFF_DATETIME = 3; // may be date or date+time
    private static final int IDX_TRIP_TIME_SECS = 4;
    private static final int IDX_TRIP_DISTANCE = 5;
    private static final int IDX_PAYMENT_TYPE = 10;
    private static final int IDX_FARE_AMOUNT = 11;
    private static final int IDX_SURCHARGE = 12;
    private static final int IDX_MTA_TAX = 13;
    private static final int IDX_TIP_AMOUNT = 14;
    private static final int IDX_TOLLS_AMOUNT = 15;
    private static final int IDX_TOTAL_AMOUNT = 16;

    // Data quality / filter thresholds
    private static final double MIN_USD = 5.0;
    private static final double MAX_USD = 300.0;

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.err.println("Usage: java SingleNodeTaxiMR <input1.csv|input1.csv.bz2> [<input2.csv|input2.csv.bz2>] [--write]");
            System.exit(2);
        }

        boolean writeFiles = false;
        List<String> argPaths = new ArrayList<>();
        for (String a : args) {
            if ("--write".equals(a)) writeFiles = true; else argPaths.add(a);
        }
        if (argPaths.size() == 0 || argPaths.size() > 2) {
            System.err.println("Error: provide one or two input files (second optional). Optionally append --write.");
            System.exit(2);
        }

        // Resolve to CSV paths (decompress if needed)
        List<Path> csvInputs = new ArrayList<>();
        for (String p : argPaths) {
            Path csv = ensureCsv(Path.of(p));
            if (csv == null) {
                System.err.println("Failed to prepare CSV for input: " + p);
                System.exit(1);
            }
            csvInputs.add(csv);
        }

        // Aggregators
        HourAgg[] hourAgg = new HourAgg[24];
        for (int i = 0; i < 24; i++) hourAgg[i] = new HourAgg();
        Map<String, DriverAgg> driverAgg = new HashMap<>(1 << 20);

        // Process files
        long totalLines = 0, badLines = 0, filteredLines = 0;
        for (Path csv : csvInputs) {
            System.out.println("Processing: " + csv);
            try (BufferedReader br = Files.newBufferedReader(csv, StandardCharsets.UTF_8)) {
                String line;
                while ((line = br.readLine()) != null) {
                    totalLines++;
                    if (line.isEmpty()) { badLines++; continue; }

                    // Fast sanity check: need at least 16 commas -> 17 fields
                    // (cheap guard; we'll still validate length after split)
                    if (countChar(line, ',') < 16) { badLines++; continue; }

                    String[] f = splitCsvSimple(line);
                    if (f.length < 17) { badLines++; continue; }

                    // Skip header-ish lines where numeric fields obviously aren't numbers
                    if (totalLines < 5 && looksLikeHeader(f)) continue;

                    // Parse needed fields with safety
                    String driverId = f[IDX_HACK_LICENSE];
                    int hour = parseHour(f[IDX_PICKUP_DATETIME], f.length > IDX_DROPOFF_DATETIME ? f[IDX_PICKUP_DATETIME + 1] : null);
                    if (hour < 0 || hour > 23) { badLines++; continue; }

                    Double totalAmt = parseDoubleSafe(f[IDX_TOTAL_AMOUNT]);
                    Double tripSecsD = parseDoubleSafe(f[IDX_TRIP_TIME_SECS]);
                    if (driverId == null || driverId.isBlank() || totalAmt == null || tripSecsD == null) { badLines++; continue; }

                    // Row-level filter for BOTH tasks
                    if (totalAmt < MIN_USD || totalAmt > MAX_USD || tripSecsD <= 0.0) {
                        filteredLines++;
                        continue;
                    }

                    long tripSecs = (long)Math.floor(tripSecsD);
                    // ---- Task 1: hour aggregates ----
                    hourAgg[hour].add(totalAmt, 1);

                    // ---- Task 2: driver aggregates ----
                    if (tripSecs > 0) {
                        driverAgg.computeIfAbsent(driverId, k -> new DriverAgg()).add(totalAmt, tripSecs);
                    }
                }
            }
        }

        // ---- Compute Task 1 Top 3 Hours ----
        List<HourResult> hourResults = new ArrayList<>();
        for (int h = 0; h < 24; h++) {
            HourAgg a = hourAgg[h];
            if (a.rideCount > 0) {
                double avg = a.totalEarnings / (double)a.rideCount;
                hourResults.add(new HourResult(h, avg, a.totalEarnings, a.rideCount));
            }
        }
        hourResults.sort((x, y) -> Double.compare(y.avgEarningsPerRide, x.avgEarningsPerRide));
        List<HourResult> top3Hours = hourResults.stream().limit(3).collect(Collectors.toList());

        // ---- Compute Task 2 Top 10 Drivers ----
        List<DriverResult> driverResults = new ArrayList<>(driverAgg.size());
        for (Map.Entry<String, DriverAgg> e : driverAgg.entrySet()) {
            DriverAgg a = e.getValue();
            if (a.totalTripSecs <= 0) continue;
            double dollarsPerMinute = a.totalEarnings / (a.totalTripSecs / 60.0);
            driverResults.add(new DriverResult(e.getKey(), dollarsPerMinute, a.totalEarnings, a.totalTripSecs));
        }
        driverResults.sort((x, y) -> Double.compare(y.dollarsPerMinute, x.dollarsPerMinute));
        List<DriverResult> top10Drivers = driverResults.stream().limit(10).collect(Collectors.toList());

        // ---- Print to console ----
        System.out.println();
        System.out.println("Task 1: Top 3 hours by Average Earnings per Ride (after filtering)");
        printTask1(top3Hours);

        System.out.println();
        System.out.println("Task 2: Top 10 drivers by Average Dollars per Minute");
        printTask2(top10Drivers);

        System.out.println();
        System.out.printf("Summary: processed %,d lines; skipped bad %,d; filtered %,d%n", totalLines, badLines, filteredLines);

        if (writeFiles) {
            writeTask1(top3Hours, Path.of("task1_top3_hours.txt"));
            writeTask2(top10Drivers, Path.of("task2_top10_drivers.txt"));
            System.out.println("Wrote task1_top3_hours.txt and task2_top10_drivers.txt");
        }
    }

    // ----- Models & Aggregators -----
    static final class HourAgg {
        double totalEarnings = 0.0;
        long rideCount = 0;
        void add(double amt, long rides) { totalEarnings += amt; rideCount += rides; }
    }

    static final class DriverAgg {
        double totalEarnings = 0.0;
        long totalTripSecs = 0;
        void add(double amt, long secs) { totalEarnings += amt; totalTripSecs += secs; }
    }

    static final class HourResult {
        final int hour;
        final double avgEarningsPerRide;
        final double totalEarnings;
        final long rideCount;
        HourResult(int hour, double avg, double sum, long cnt) {
            this.hour = hour; this.avgEarningsPerRide = avg; this.totalEarnings = sum; this.rideCount = cnt;
        }
    }

    static final class DriverResult {
        final String driverId;
        final double dollarsPerMinute;
        final double totalEarnings;
        final long totalTripSecs;
        DriverResult(String id, double dpm, double sum, long secs) {
            this.driverId = id; this.dollarsPerMinute = dpm; this.totalEarnings = sum; this.totalTripSecs = secs;
        }
    }

    // ----- IO & Utility -----

    private static Path ensureCsv(Path input) {
        try {
            String name = input.getFileName().toString();
            if (name.endsWith(".csv")) {
                if (!Files.isRegularFile(input)) {
                    System.err.println("CSV not found: " + input);
                    return null;
                }
                return input.toAbsolutePath();
            }
            if (name.endsWith(".csv.bz2") || name.endsWith(".bz2")) {
                Path csv = stripBz2(input);
                if (Files.isRegularFile(csv)) {
                    return csv.toAbsolutePath();
                }
                System.out.println("CSV not found alongside bz2; attempting to decompress via system 'bzip2'...");
                boolean ok = decompressWithSystemBzip2(input);
                if (ok && Files.isRegularFile(csv)) return csv.toAbsolutePath();
                System.err.println("Decompression failed. Please install 'bzip2' (e.g., apt-get install bzip2) or decompress manually.");
                return null;
            }
            System.err.println("Unsupported input extension (expect .csv or .csv.bz2): " + input);
            return null;
        } catch (Exception e) {
            e.printStackTrace();
            return null;
        }
    }

    private static Path stripBz2(Path p) {
        String s = p.toString();
        if (s.endsWith(".csv.bz2")) return Path.of(s.substring(0, s.length() - ".bz2".length()));
        if (s.endsWith(".bz2")) return Path.of(s.substring(0, s.length() - ".bz2".length()));
        return p;
    }

    private static boolean decompressWithSystemBzip2(Path bz2) {
        try {
            // Use: bzip2 -dk <file>
            ProcessBuilder pb = new ProcessBuilder("bash", "-lc", "bzip2 -dk -- '" + bz2.toString().replace("'", "'\\''") + "'");
            pb.inheritIO();
            Process p = pb.start();
            int code = p.waitFor();
            return code == 0;
        } catch (Exception e) {
            e.printStackTrace();
            return false;
        }
    }

    private static void printTask1(List<HourResult> list) {
        System.out.printf("%-6s %-18s %-16s %-10s%n", "Hour", "Avg$/Ride", "Total$", "Rides");
        for (HourResult r : list) {
            System.out.printf("%-6d %-18.6f %-16.2f %-10d%n", r.hour, r.avgEarningsPerRide, r.totalEarnings, r.rideCount);
        }
    }

    private static void printTask2(List<DriverResult> list) {
        System.out.printf("%-34s %-16s %-16s %-12s%n", "DriverID", "$/Minute", "Total$", "TripSecs");
        for (DriverResult r : list) {
            System.out.printf("%-34s %-16.6f %-16.2f %-12d%n", r.driverId, r.dollarsPerMinute, r.totalEarnings, r.totalTripSecs);
        }
    }

    private static void writeTask1(List<HourResult> list, Path out) {
        try (BufferedWriter bw = Files.newBufferedWriter(out, StandardCharsets.UTF_8)) {
            bw.write(String.format("%-6s %-18s %-16s %-10s%n", "Hour", "Avg$/Ride", "Total$", "Rides"));
            for (HourResult r : list) {
                bw.write(String.format("%-6d %-18.6f %-16.2f %-10d%n", r.hour, r.avgEarningsPerRide, r.totalEarnings, r.rideCount));
            }
        } catch (IOException e) {
            System.err.println("Failed writing " + out + ": " + e.getMessage());
        }
    }

    private static void writeTask2(List<DriverResult> list, Path out) {
        try (BufferedWriter bw = Files.newBufferedWriter(out, StandardCharsets.UTF_8)) {
            bw.write(String.format("%-34s %-16s %-16s %-12s%n", "DriverID", "$/Minute", "Total$", "TripSecs"));
            for (DriverResult r : list) {
                bw.write(String.format("%-34s %-16.6f %-16.2f %-12d%n", r.driverId, r.dollarsPerMinute, r.totalEarnings, r.totalTripSecs));
            }
        } catch (IOException e) {
            System.err.println("Failed writing " + out + ": " + e.getMessage());
        }
    }

    private static boolean looksLikeHeader(String[] f) {
        // crude check: any required numeric field contains non-numeric token typical of headers
        return !isNumericish(f[IDX_TRIP_TIME_SECS]) || !isNumericish(f[IDX_TOTAL_AMOUNT]);
    }

    private static boolean isNumericish(String s) {
        if (s == null) return false;
        s = s.trim();
        if (s.isEmpty()) return false;
        int dots = 0, sign = 0;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '+' || c == '-') { if (i != 0) return false; sign++; if (sign > 1) return false; continue; }
            if (c == '.') { dots++; if (dots > 1) return false; continue; }
            if (!Character.isDigit(c)) return false;
        }
        return true;
    }

    private static Double parseDoubleSafe(String s) {
        try { return Double.parseDouble(s.trim()); } catch (Exception e) { return null; }
    }

    private static int parseHour(String pickupDateTime, String maybeTime) {
        // Tries multiple formats: "YYYY-MM-DD HH:MM:SS" or (date, time) split across fields.
        if (pickupDateTime != null) {
            String t = pickupDateTime.trim();
            int space = t.indexOf(' ');
            if (space >= 0) {
                String time = t.substring(space + 1).trim();
                int colon = time.indexOf(':');
                if (colon > 0) {
                    try { return Integer.parseInt(time.substring(0, colon)); } catch (Exception ignore) {}
                }
            } else if (t.indexOf(':') > 0) { // already just time
                int colon = t.indexOf(':');
                try { return Integer.parseInt(t.substring(0, colon)); } catch (Exception ignore) {}
            }
        }
        if (maybeTime != null) {
            String tt = maybeTime.trim();
            int colon = tt.indexOf(':');
            if (colon > 0) {
                try { return Integer.parseInt(tt.substring(0, colon)); } catch (Exception ignore) {}
            }
        }
        return -1; // unknown
    }

    private static int countChar(String s, char c) {
        int n = 0; for (int i = 0; i < s.length(); i++) if (s.charAt(i) == c) n++; return n;
    }

    /**
     * Extremely small CSV splitter. Assumes fields do not contain commas and are not quoted.
     * Trims whitespace around fields. Good enough for the provided dataset.
     */
    private static String[] splitCsvSimple(String line) {
        List<String> out = new ArrayList<>(17);
        int start = 0, len = line.length();
        for (int i = 0; i < len; i++) {
            if (line.charAt(i) == ',') {
                out.add(line.substring(start, i).trim());
                start = i + 1;
            }
        }
        out.add(line.substring(start).trim());
        return out.toArray(new String[0]);
    }
}

