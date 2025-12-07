package edu.cs.utexas.HadoopEx;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.NullOutputFormat;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FSDataInputStream;
import java.io.IOException;

/**
 * Task 1: closed-form (m,b) on (tripDistance, fare)
 * Task 2: full-batch GD on RAW features; print SSE cost + (m,b) per epoch
 * Task 3: Vectorized GD with mean normalization per feature; print SSE cost + de-normalized b,m0..m3 per epoch
 */
public class TaxiGD {

    // ----------------------------- Shared parsing & cleanup -----------------------------

    static final class Row {
        double tripSecs;  // idx 4
        double tripDist;  // idx 5
        double fare;      // idx 11
        double tolls;     // idx 15
        double total;     // idx 16
    }

    /** Returns null if line is malformed or fails cleanup rules. */
    static Row parseAndClean(String line) {
        String[] f = line.split(",", -1);
        if (f.length < 17) return null;
        try {
            double tripSecs = parseD(f[4]);
            double tripDist = parseD(f[5]);
            double fare     = parseD(f[11]);
            double tolls    = parseD(f[15]);
            double total    = parseD(f[16]);

            // Cleanup (per spec)
            if (tripSecs < 120.0 || tripSecs > 3600.0) return null; // 2 min .. 1 hr
            if (fare < 3.0 || fare > 200.0) return null;
            if (tripDist < 1.0 || tripDist > 50.0) return null;
            if (tolls < 3.0) return null;

            Row r = new Row();
            r.tripSecs = tripSecs;
            r.tripDist = tripDist;
            r.fare     = fare;
            r.tolls    = tolls;
            r.total    = total;
            return r;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    static double parseD(String s) { return Double.parseDouble(s.trim()); }

    // ------- Writable array helper --------
    public static class DoubleArrayWritable extends ArrayWritable {
        public DoubleArrayWritable() { super(DoubleWritable.class); }
        public DoubleArrayWritable(DoubleWritable[] v) { super(DoubleWritable.class, v); }
    }

    // -------------------- Double counters (avoid writing reducer text) --------------------

    static final class DCounters {
        static final String G2 = "GD2";     // Task 2 group
        static final String G3 = "GD3";     // Task 3 group
        static final long SCALE = 1_000_000_000L; // scale doubles into longs

        static void add(Counter c, double v) { c.increment(Math.round(v * SCALE)); }
        static double get(Counters cs, String group, String name) {
            Counter c = cs.findCounter(group, name);
            return (c == null ? 0.0 : c.getValue() / (double) SCALE);
        }
    }

    // ================================= TASK 1: Exact LR =================================

    public static class T1Map extends Mapper<Object, Text, IntWritable, DoubleArrayWritable> {
        private static final IntWritable ONE = new IntWritable(1);

        @Override
        protected void map(Object k, Text v, Context ctx) throws IOException, InterruptedException {
            Row r = parseAndClean(v.toString());
            if (r == null) return;

            double x = r.tripDist;
            double y = r.fare;

            ctx.write(ONE, new DoubleArrayWritable(new DoubleWritable[] {
                new DoubleWritable(1.0),          // n
                new DoubleWritable(x),            // sumX
                new DoubleWritable(y),            // sumY
                new DoubleWritable(x * x),        // sumX2
                new DoubleWritable(x * y)         // sumXY
            }));
        }
    }

    public static class T1Combine extends Reducer<IntWritable, DoubleArrayWritable,
                                                  IntWritable, DoubleArrayWritable> {
        @Override
        protected void reduce(IntWritable key, Iterable<DoubleArrayWritable> vals, Context ctx)
                throws IOException, InterruptedException {
            double n = 0, sumX = 0, sumY = 0, sumX2 = 0, sumXY = 0;
            for (DoubleArrayWritable daw : vals) {
                Writable[] w = daw.get();
                n     += ((DoubleWritable)w[0]).get();
                sumX  += ((DoubleWritable)w[1]).get();
                sumY  += ((DoubleWritable)w[2]).get();
                sumX2 += ((DoubleWritable)w[3]).get();
                sumXY += ((DoubleWritable)w[4]).get();
            }
            ctx.write(key, new DoubleArrayWritable(new DoubleWritable[]{
                new DoubleWritable(n),
                new DoubleWritable(sumX),
                new DoubleWritable(sumY),
                new DoubleWritable(sumX2),
                new DoubleWritable(sumXY)
            }));
        }
    }

    public static class T1Reduce extends Reducer<IntWritable, DoubleArrayWritable, Text, Text> {
        @Override
        protected void reduce(IntWritable key, Iterable<DoubleArrayWritable> vals, Context ctx)
                throws IOException, InterruptedException {
            double n = 0, sumX = 0, sumY = 0, sumX2 = 0, sumXY = 0;
            for (DoubleArrayWritable daw : vals) {
                Writable[] w = daw.get();
                n     += ((DoubleWritable)w[0]).get();
                sumX  += ((DoubleWritable)w[1]).get();
                sumY  += ((DoubleWritable)w[2]).get();
                sumX2 += ((DoubleWritable)w[3]).get();
                sumXY += ((DoubleWritable)w[4]).get();
            }
            double denom = (n * sumX2 - sumX * sumX);
            if (denom == 0.0) {
                ctx.write(new Text("error"), new Text("denominator zero; cannot compute m,b"));
                return;
            }
            double m = (n * sumXY - sumX * sumY) / denom;
            double b = (sumX2 * sumY - sumX * sumXY) / denom;

            ctx.write(new Text("n,sumX,sumY,sumX2,sumXY"),
                      new Text(String.format("%.0f,%.6f,%.6f,%.6f,%.6f", n, sumX, sumY, sumX2, sumXY)));
            ctx.write(new Text("m"), new Text(String.format("%.8f", m)));
            ctx.write(new Text("b"), new Text(String.format("%.8f", b)));
        }
    }

    // ======================= STATS JOBS (Task 3 only) =======================

    /** Task 3 stats: means for timeSecs, dist, fare, tolls. */
    public static class Stats3Map extends Mapper<Object, Text, IntWritable, DoubleArrayWritable> {
        private static final IntWritable ONE = new IntWritable(1);
        @Override
        protected void map(Object k, Text v, Context ctx) throws IOException, InterruptedException {
            Row r = parseAndClean(v.toString());
            if (r == null) return;
            ctx.write(ONE, new DoubleArrayWritable(new DoubleWritable[]{
                new DoubleWritable(r.tripSecs),  // sum time
                new DoubleWritable(r.tripDist),  // sum dist
                new DoubleWritable(r.fare),      // sum fare
                new DoubleWritable(r.tolls),     // sum tolls
                new DoubleWritable(1.0)          // n
            }));
        }
    }
    public static class Stats3Reduce extends Reducer<IntWritable, DoubleArrayWritable, Text, Text> {
        @Override
        protected void reduce(IntWritable key, Iterable<DoubleArrayWritable> vals, Context ctx)
                throws IOException, InterruptedException {
            double s0=0,s1=0,s2=0,s3=0,n=0;
            for (DoubleArrayWritable daw : vals) {
                Writable[] w = daw.get();
                s0 += ((DoubleWritable)w[0]).get();
                s1 += ((DoubleWritable)w[1]).get();
                s2 += ((DoubleWritable)w[2]).get();
                s3 += ((DoubleWritable)w[3]).get();
                n  += ((DoubleWritable)w[4]).get();
            }
            ctx.write(new Text("mean_time"),  new Text(String.format("%.10f", s0/n)));
            ctx.write(new Text("mean_dist"),  new Text(String.format("%.10f", s1/n)));
            ctx.write(new Text("mean_fare"),  new Text(String.format("%.10f", s2/n)));
            ctx.write(new Text("mean_tolls"), new Text(String.format("%.10f", s3/n)));
            ctx.write(new Text("n"),          new Text(String.format("%.0f", n)));
        }
    }

    // ================================= TASK 2: GD (RAW, no normalization) =================================

    /** Mapper: emit partials for raw x,y. */
    public static class GD2Map extends Mapper<Object, Text, IntWritable, DoubleArrayWritable> {
        private static final IntWritable ONE = new IntWritable(1);
        private double m, b;

        @Override
        protected void setup(Context ctx) {
            Configuration c = ctx.getConfiguration();
            m = c.getFloat("gd2.m", 0.0f);
            b = c.getFloat("gd2.b", 0.0f);
        }

        @Override
        protected void map(Object k, Text v, Context ctx) throws IOException, InterruptedException {
            Row r = parseAndClean(v.toString());
            if (r == null) return;

            double x = r.tripDist;
            double y = r.fare;
            double err = y - (m * x + b);

            // emit partials: [-x*err, -err, err^2, 1]
            ctx.write(ONE, new DoubleArrayWritable(new DoubleWritable[]{
                new DoubleWritable(-x * err),    // sum_dm (unscaled)
                new DoubleWritable(-err),        // sum_db (unscaled)
                new DoubleWritable(err * err),   // squared error
                new DoubleWritable(1.0)          // count
            }));
        }
    }

    public static class GD2Combine extends Reducer<IntWritable, DoubleArrayWritable,
                                                   IntWritable, DoubleArrayWritable> {
        @Override
        protected void reduce(IntWritable key, Iterable<DoubleArrayWritable> vals, Context ctx)
                throws IOException, InterruptedException {
            double s0 = 0, s1 = 0, s2 = 0, n = 0;
            for (DoubleArrayWritable daw : vals) {
                Writable[] w = daw.get();
                s0 += ((DoubleWritable)w[0]).get();
                s1 += ((DoubleWritable)w[1]).get();
                s2 += ((DoubleWritable)w[2]).get();
                n  += ((DoubleWritable)w[3]).get();
            }
            ctx.write(key, new DoubleArrayWritable(new DoubleWritable[]{
                new DoubleWritable(s0),
                new DoubleWritable(s1),
                new DoubleWritable(s2),
                new DoubleWritable(n)
            }));
        }
    }

    /** Reducer stores MEAN dm, MEAN db, and MSE in counters (and N). */
    public static class GD2Reduce extends Reducer<IntWritable, DoubleArrayWritable, NullWritable, NullWritable> {
        @Override
        protected void reduce(IntWritable key, Iterable<DoubleArrayWritable> vals, Context ctx)
                throws IOException, InterruptedException {
            double s0 = 0, s1 = 0, s2 = 0, n = 0;
            for (DoubleArrayWritable daw : vals) {
                Writable[] w = daw.get();
                s0 += ((DoubleWritable)w[0]).get(); // sum dm
                s1 += ((DoubleWritable)w[1]).get(); // sum db
                s2 += ((DoubleWritable)w[2]).get(); // sum sq err
                n  += ((DoubleWritable)w[3]).get();
            }
            if (!Double.isFinite(s0) || !Double.isFinite(s1) || !Double.isFinite(s2) || n <= 0) {
                throw new IOException("NaN/Inf in GD2Reduce or n<=0");
            }
            DCounters.add(ctx.getCounter(DCounters.G2, "mean_dm"), s0 / n);
            DCounters.add(ctx.getCounter(DCounters.G2, "mean_db"), s1 / n);
            DCounters.add(ctx.getCounter(DCounters.G2, "mse"),     s2 / n); // store MSE
            DCounters.add(ctx.getCounter(DCounters.G2, "n"),       n);
        }
    }

    // ================================= TASK 3: Vectorized GD with normalization =================================

    public static class VMap extends Mapper<Object, Text, IntWritable, DoubleArrayWritable> {
        private static final IntWritable ONE = new IntWritable(1);
        private double[] thetaN; // [b', w'_time, w'_dist, w'_fare, w'_tolls]
        private double[] means;  // [μ_time, μ_dist, μ_fare, μ_tolls]

        @Override
        protected void setup(Context ctx) {
            Configuration c = ctx.getConfiguration();
            thetaN = new double[5];
            for (int i = 0; i < 5; i++) thetaN[i] = c.getFloat("v.thetaN." + i, 0.1f);
            means = new double[4];
            means[0] = c.getDouble("norm.mean.time", 1.0);
            means[1] = c.getDouble("norm.mean.dist", 1.0);
            means[2] = c.getDouble("norm.mean.fare", 1.0);
            means[3] = c.getDouble("norm.mean.tolls",1.0);
            for (int j=0;j<4;j++) if (means[j]==0.0) means[j]=1.0;
        }

        @Override
        protected void map(Object k, Text v, Context ctx) throws IOException, InterruptedException {
            Row r = parseAndClean(v.toString());
            if (r == null) return;

            // mean normalization: x' = (x - μ)/μ
            double[] xN = new double[] {
                1.0,
                (r.tripSecs - means[0]) / means[0],
                (r.tripDist - means[1]) / means[1],
                (r.fare     - means[2]) / means[2],
                (r.tolls    - means[3]) / means[3]
            };
            double y = r.total;

            double yhat = 0.0;
            for (int j = 0; j < 5; j++) yhat += thetaN[j] * xN[j];
            double err = y - yhat;

            // emit [g0..g4, cost, count] with g_j = -err * xN_j
            ctx.write(ONE, new DoubleArrayWritable(new DoubleWritable[]{
                new DoubleWritable(-err * xN[0]),
                new DoubleWritable(-err * xN[1]),
                new DoubleWritable(-err * xN[2]),
                new DoubleWritable(-err * xN[3]),
                new DoubleWritable(-err * xN[4]),
                new DoubleWritable(err * err),
                new DoubleWritable(1.0)
            }));
        }
    }

    public static class VCombine extends Reducer<IntWritable, DoubleArrayWritable,
                                                 IntWritable, DoubleArrayWritable> {
        @Override
        protected void reduce(IntWritable key, Iterable<DoubleArrayWritable> vals, Context ctx)
                throws IOException, InterruptedException {
            double[] g = new double[5];
            double sumCost = 0.0, n = 0.0;
            for (DoubleArrayWritable daw : vals) {
                Writable[] w = daw.get();
                for (int j = 0; j < 5; j++) g[j] += ((DoubleWritable)w[j]).get();
                sumCost += ((DoubleWritable)w[5]).get();
                n       += ((DoubleWritable)w[6]).get();
            }
            ctx.write(key, new DoubleArrayWritable(new DoubleWritable[]{
                new DoubleWritable(g[0]),
                new DoubleWritable(g[1]),
                new DoubleWritable(g[2]),
                new DoubleWritable(g[3]),
                new DoubleWritable(g[4]),
                new DoubleWritable(sumCost),
                new DoubleWritable(n)
            }));
        }
    }

    public static class VReduce extends Reducer<IntWritable, DoubleArrayWritable, NullWritable, NullWritable> {
        @Override
        protected void reduce(IntWritable key, Iterable<DoubleArrayWritable> vals, Context ctx)
                throws IOException, InterruptedException {
            double[] g = new double[5];
            double sumCost = 0.0, n = 0.0;

            for (DoubleArrayWritable daw : vals) {
                Writable[] w = daw.get();
                for (int j = 0; j < 5; j++) g[j] += ((DoubleWritable)w[j]).get();
                sumCost += ((DoubleWritable)w[5]).get();
                n       += ((DoubleWritable)w[6]).get();
            }
            if (!Double.isFinite(sumCost) || n <= 0 ||
                !Double.isFinite(g[0]) || !Double.isFinite(g[1]) ||
                !Double.isFinite(g[2]) || !Double.isFinite(g[3]) || !Double.isFinite(g[4])) {
                throw new IOException("NaN/Inf in VReduce or n<=0");
            }
            // store MEANS
            DCounters.add(ctx.getCounter(DCounters.G3, "mean_g0"), g[0]/n);
            DCounters.add(ctx.getCounter(DCounters.G3, "mean_g1"), g[1]/n);
            DCounters.add(ctx.getCounter(DCounters.G3, "mean_g2"), g[2]/n);
            DCounters.add(ctx.getCounter(DCounters.G3, "mean_g3"), g[3]/n);
            DCounters.add(ctx.getCounter(DCounters.G3, "mean_g4"), g[4]/n);
            DCounters.add(ctx.getCounter(DCounters.G3, "mse"),      sumCost/n);
            DCounters.add(ctx.getCounter(DCounters.G3, "n"),        n);
        }
    }

    // ===================================== DRIVER =====================================

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.err.println("Usage:");
            System.err.println("  task1 <input> <out_dir_task1>");
            System.err.println("  task2 <input> <scratch_dir> [learningRate=0.001] [iters=100]");
            System.err.println("  task3 <input> <scratch_dir> [learningRate=0.001] [iters=100]");
            System.exit(2);
        }

        String mode = args[0].toLowerCase();
        switch (mode) {
            case "task1":
                if (args.length < 3) { System.err.println("Usage: task1 <input> <out_dir_task1>"); System.exit(2); }
                runTask1(args[1], args[2]); break;

            case "task2": {
                if (args.length < 3) { System.err.println("Usage: task2 <input> <scratch_dir> [lr] [iters]"); System.exit(2); }
                double lr   = (args.length >= 4) ? Double.parseDouble(args[3]) : 0.001;
                int iters   = (args.length >= 5) ? Integer.parseInt(args[4])     : 100;
                runTask2_GD_Raw(args[1], args[2], lr, iters); break;
            }

            case "task3": {
                if (args.length < 3) { System.err.println("Usage: task3 <input> <scratch_dir> [lr] [iters]"); System.exit(2); }
                double lr   = (args.length >= 4) ? Double.parseDouble(args[3]) : 0.001;
                int iters   = (args.length >= 5) ? Integer.parseInt(args[4])     : 100;
                runTask3_GD_Normalized(args[1], args[2], lr, iters); break;
            }

            default: System.err.println("Unknown mode: " + mode); System.exit(2);
        }
    }

    private static void applyLocalDefaults(Configuration conf) {
        conf.set("mapreduce.framework.name",
                System.getProperty("mapreduce.framework.name", "local"));
        conf.set("fs.defaultFS",
                System.getProperty("fs.defaultFS", "file:///"));
    }

    private static void runTask1(String input, String out) throws Exception {
        Configuration conf = new Configuration();
        applyLocalDefaults(conf);

        Job job = Job.getInstance(conf, "Task1-ExactLR");
        job.setJarByClass(TaxiGD.class);

        job.setMapperClass(T1Map.class);
        job.setMapOutputKeyClass(IntWritable.class);
        job.setMapOutputValueClass(DoubleArrayWritable.class);
        job.setCombinerClass(T1Combine.class);
        job.setReducerClass(T1Reduce.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        job.setNumReduceTasks(1);

        FileInputFormat.addInputPath(job, new Path(input));
        FileOutputFormat.setOutputPath(job, new Path(out));

        if (!job.waitForCompletion(true)) System.exit(1);
    }

    // -------------------------- Stats helper (Task 3) --------------------------

    /** Run stats for 4 means (time, dist, fare, tolls). */
    private static double[] computeMeans4(String input, String scratchDir) throws Exception {
        Configuration conf = new Configuration(); applyLocalDefaults(conf);
        Path out = new Path(scratchDir, "stats_task3");
        Job job = Job.getInstance(conf, "Stats-Task3-Means4");
        job.setJarByClass(TaxiGD.class);
        job.setMapperClass(Stats3Map.class);
        job.setReducerClass(Stats3Reduce.class);
        job.setMapOutputKeyClass(IntWritable.class);
        job.setMapOutputValueClass(DoubleArrayWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        job.setNumReduceTasks(1);
        FileInputFormat.addInputPath(job, new Path(input));
        FileOutputFormat.setOutputPath(job, out);
        if (!job.waitForCompletion(true)) throw new IOException("Stats3 failed");

        double[] means = new double[]{1,1,1,1};
        Configuration rc = job.getConfiguration();
        FileSystem fs = out.getFileSystem(rc);
        Path p = new Path(out, "part-r-00000");
        try (FSDataInputStream is = fs.open(p);
             BufferedReader br = new BufferedReader(new InputStreamReader(is))) {
            String s;
            while ((s = br.readLine()) != null) {
                String[] kv = s.split("\t");
                if (kv.length != 2) continue;
                switch (kv[0]) {
                    case "mean_time":  means[0] = Double.parseDouble(kv[1]); break;
                    case "mean_dist":  means[1] = Double.parseDouble(kv[1]); break;
                    case "mean_fare":  means[2] = Double.parseDouble(kv[1]); break;
                    case "mean_tolls": means[3] = Double.parseDouble(kv[1]); break;
                }
            }
        }
        for (int i=0;i<4;i++) if (means[i]==0.0) means[i]=1.0;
        return means;
    }

    // -------------------------- Logging helper --------------------------

    static void writeLine(Configuration conf, Path file, String line) throws IOException {
        FileSystem fs = file.getFileSystem(conf);
        Path parent = file.getParent();
        if (parent != null) fs.mkdirs(parent);
        try (org.apache.hadoop.fs.FSDataOutputStream out = fs.create(file, true)) {
            out.write((line + System.lineSeparator()).getBytes("UTF-8"));
        }
    }

    // -------------------------- Task 2 runner (RAW) --------------------------

    private static void runTask2_GD_Raw(String input, String scratchDir, double lr, int iters) throws Exception {
        Configuration base = new Configuration(); applyLocalDefaults(base);

        // init params
        double m = 0.0, b = 0.0;

        for (int it = 1; it <= iters; it++) {
            Configuration conf = new Configuration(base);
            conf.setFloat("gd2.m", (float)m);
            conf.setFloat("gd2.b", (float)b);

            Job job = Job.getInstance(conf, "Task2-GD-Raw-iter-" + it);
            job.setJarByClass(TaxiGD.class);

            job.setMapperClass(GD2Map.class);
            job.setMapOutputKeyClass(IntWritable.class);
            job.setMapOutputValueClass(DoubleArrayWritable.class);
            job.setCombinerClass(GD2Combine.class);
            job.setReducerClass(GD2Reduce.class);

            job.setOutputKeyClass(NullWritable.class);
            job.setOutputValueClass(NullWritable.class);
            job.setInputFormatClass(TextInputFormat.class);
            job.setOutputFormatClass(NullOutputFormat.class);
            job.setNumReduceTasks(1);

            FileInputFormat.addInputPath(job, new Path(input));
            if (!job.waitForCompletion(true)) System.exit(1);

            Counters cs = job.getCounters();
            double mean_dm = DCounters.get(cs, DCounters.G2, "mean_dm");
            double mean_db = DCounters.get(cs, DCounters.G2, "mean_db");
            double mse     = DCounters.get(cs, DCounters.G2, "mse");
            double n       = DCounters.get(cs, DCounters.G2, "n");

            // update: grad = 2 * mean_deriv
            m -= lr * (2.0 * mean_dm);
            b -= lr * (2.0 * mean_db);

            // SPEC wants SSE: cost = MSE * N
            double cost = mse * n;

            String logLine = String.format("Iter %3d | cost=%.6f | m=%.8f | b=%.8f", it, cost, m, b);
            System.out.println(logLine);
            Path t2Log = new Path(scratchDir, String.format("logs_task2/epoch-%03d.txt", it));
            writeLine(base, t2Log, logLine);
        }
    }

    // -------------------------- Task 3 runner (normalized) --------------------------

    private static void runTask3_GD_Normalized(String input, String scratchDir, double lr, int iters) throws Exception {
        Configuration base = new Configuration(); applyLocalDefaults(base);

        // 1) means for 4 features (time, dist, fare, tolls)
        double[] means = computeMeans4(input, scratchDir); // [μ_time, μ_dist, μ_fare, μ_tolls]

        // 2) normalized params init (bias + 4 weights)
        double[] thetaN = new double[]{0.1, 0.1, 0.1, 0.1, 0.1};

        for (int it = 1; it <= iters; it++) {
            Configuration conf = new Configuration(base);
            for (int j = 0; j < 5; j++) conf.setFloat("v.thetaN." + j, (float)thetaN[j]);
            conf.setDouble("norm.mean.time",  means[0]);
            conf.setDouble("norm.mean.dist",  means[1]);
            conf.setDouble("norm.mean.fare",  means[2]);
            conf.setDouble("norm.mean.tolls", means[3]);

            Job job = Job.getInstance(conf, "Task3-GD-Norm-iter-" + it);
            job.setJarByClass(TaxiGD.class);

            job.setMapperClass(VMap.class);
            job.setMapOutputKeyClass(IntWritable.class);
            job.setMapOutputValueClass(DoubleArrayWritable.class);
            job.setCombinerClass(VCombine.class);
            job.setReducerClass(VReduce.class);

            job.setOutputKeyClass(NullWritable.class);
            job.setOutputValueClass(NullWritable.class);
            job.setInputFormatClass(TextInputFormat.class);
            job.setOutputFormatClass(NullOutputFormat.class);
            job.setNumReduceTasks(1);

            FileInputFormat.addInputPath(job, new Path(input));
            if (!job.waitForCompletion(true)) System.exit(1);

            Counters cs = job.getCounters();
            double[] mean_gN = new double[5];
            mean_gN[0] = DCounters.get(cs, DCounters.G3, "mean_g0");
            mean_gN[1] = DCounters.get(cs, DCounters.G3, "mean_g1");
            mean_gN[2] = DCounters.get(cs, DCounters.G3, "mean_g2");
            mean_gN[3] = DCounters.get(cs, DCounters.G3, "mean_g3");
            mean_gN[4] = DCounters.get(cs, DCounters.G3, "mean_g4");
            double mse = DCounters.get(cs, DCounters.G3, "mse");
            double n   = DCounters.get(cs, DCounters.G3, "n");

            // update in normalized space: grad = 2*mean_g
            for (int j = 0; j < 5; j++) {
                double grad = 2.0 * mean_gN[j];
                thetaN[j] -= lr * grad;
            }

            // convert to original space:
            // W_j = w'_j / μ_j,  B = b' - Σ w'_j
            double[] W = new double[4];
            W[0] = thetaN[1] / means[0]; // m0 (tripTime)
            W[1] = thetaN[2] / means[1]; // m1 (tripDistance)
            W[2] = thetaN[3] / means[2]; // m2 (fareAmount)
            W[3] = thetaN[4] / means[3]; // m3 (tollsAmount)
            double B = thetaN[0] - (thetaN[1] + thetaN[2] + thetaN[3] + thetaN[4]);

            // SPEC "cost" (SSE), not MSE
            double cost = mse * n;

            String logLine = String.format(
                "Iter %3d | cost=%.6f | b=%.7f | m0=%.7e | m1=%.7f | m2=%.7f | m3=%.7f",
                it, cost, B, W[0], W[1], W[2], W[3]
            );
            System.out.println(logLine);
            Path t3Log = new Path(scratchDir, String.format("logs_task3/epoch-%03d.txt", it));
            writeLine(base, t3Log, logLine);
        }
    }

    // --------------------------- tiny helper: read one line (used by stats) ---------------------------

    static class HDFSOneLineReader {
        static String readFirstLine(Configuration conf, Path outDir) throws IOException {
            FileSystem fs = outDir.getFileSystem(conf);

            Path candidate = new Path(outDir, "part-r-00000");
            if (!fs.exists(candidate)) {
                FileStatus[] list = fs.listStatus(outDir);
                if (list == null) return null;
                for (FileStatus st : list) {
                    String name = st.getPath().getName();
                    if (name.startsWith("part-r-")) { candidate = st.getPath(); break; }
                }
                if (!fs.exists(candidate)) return null;
            }

            try (FSDataInputStream in = fs.open(candidate);
                 BufferedReader br = new BufferedReader(new InputStreamReader(in))) {
                String s;
                while ((s = br.readLine()) != null) {
                    s = s.trim();
                    if (!s.isEmpty()) return s;
                }
                return null;
            }
        }
    }
}
