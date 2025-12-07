package edu.utexas.cs.cs378;


import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.Comparator;

//get size
import org.openjdk.jol.info.ClassLayout;
import org.openjdk.jol.info.GraphLayout;



import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.io.Output;

//bz5346 Two cores, takes as input a text cvs file. Prases, sorts and packages into small files.

public class TwoCoreReader {
    public static long PER_THREAD_SOFT_MB = 750; // 750MB per thread
    public static long MAX_RUN_FILE_BYTES = 800L * 1024 * 1024; // 800MB max run file size
    public static int READER_BUFFER_BYTES = 1 << 23; // 8MB buffer

    public static String tempPrefix = "temp_w";
    public static String tempSuffix = ".kryo";

    public static long RECORDS_PER_TEMP_FILE = 2000000; // 10 million records per temp file
    // New static variable to define the number of records per sub-batch within a Kryo file
    public static int RECORDS_PER_KRYO_SUB_BATCH = 1000; // 10,000 records per sub-batch

    //Stats
    public static AtomicLong totalLines = new AtomicLong(0);
    public static AtomicLong totalValidLines = new AtomicLong(0);
    // Array to store 10 invalid lines for logging
    public static String[] invalidLines = new String[10];
    public static AtomicInteger invalidLineCount = new AtomicInteger(0);

    //Helps workers split the CSV into 2 parts, making sure we start at a new line
    static long alignToNextNewLine(FileChannel fileChannel, long position, long fileSize) throws IOException {
        if (position <= 0) position = 0;
        if (position >= fileSize) return -1;
        fileChannel.position(position);
        ByteBuffer buffer = ByteBuffer.allocate(64 * 1024); // 64KB buffer
        while (position < fileSize) {
            buffer.clear();
            int bytesRead = fileChannel.read(buffer);
            if (bytesRead == -1) {
                break; // End of file
            }
            buffer.flip();
            for (int i = 0; i < bytesRead; i++) {
                if (buffer.get() == '\n') {
                    return position + i + 1; // Return position after the newline
                }
            }
        }
        return -1;
    }

    // BoundedInputStream definition
    public static class BoundedInputStream extends InputStream {
        private final InputStream delegate;
        private long bytesRemaining;

        public BoundedInputStream(InputStream delegate, long length) {
            this.delegate = delegate;
            this.bytesRemaining = length;
        }

        @Override
        public int read() throws IOException {
            if (bytesRemaining <= 0) {
                return -1;
            }
            int result = delegate.read();
            if (result != -1) {
                bytesRemaining--;
            }
            return result;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (bytesRemaining <= 0) {
                return -1;
            }
            int bytesToRead = (int) Math.min(len, bytesRemaining);
            int result = delegate.read(b, off, bytesToRead);
            if (result != -1) {
                bytesRemaining -= result;
            }
            return result;
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }

    public static List<Path> generateSortedTempFromCSV(Path csvPath, Path outDir) throws Exception {
        Files.createDirectories(outDir);
        //TODO safety checks for not doing work again

        long fileSize = Files.size(csvPath);
        int numCores = 2;
        //Runtime.getRuntime().availableProcessors();

        try (FileChannel fileChannel = FileChannel.open(csvPath);
             BufferedReader reader = new BufferedReader(new InputStreamReader(Channels.newInputStream(fileChannel)),
                     READER_BUFFER_BYTES)) {
            long mid = fileSize / 2;
            long worker1Start = 0;
            long worker2Start = alignToNextNewLine(fileChannel, mid, fileSize);
            if (worker2Start < 0) {
                System.out.println("[!!!] File too small to split, processing with one worker.");
                worker2Start = fileSize; // all work to worker 1. We don't want this
            }

            Worker.Range worker1Range = new Worker.Range(worker1Start, worker2Start);
            Worker.Range worker2Range = new Worker.Range(worker2Start, fileSize);

            ExecutorService executor = Executors.newFixedThreadPool(numCores);
            List<Future<List<Path>>> futures = new ArrayList<>();

            // Submit worker 1
            futures.add(executor.submit(new Worker(0, csvPath, worker1Range, outDir)));

            // Submit worker 2 (only if split is valid)
            if (worker2Start < fileSize) {
                futures.add(executor.submit(new Worker(1, csvPath, worker2Range, outDir)));
            }

            List<Path> allProducedTempFiles = new ArrayList<>();
            for (Future<List<Path>> future : futures) {
                allProducedTempFiles.addAll(future.get()); // Get results from each worker
            }

            executor.shutdown();
            Arrays.stream(invalidLines).forEach(invalidLine -> System.out.println(invalidLine));
            return allProducedTempFiles;
        }
    }

    // WORKER CLASS &&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&
    static class Worker implements Callable<List<Path>> {
        final int id;
        final Path csvPath;
        final Range range;
        final Path outDir;

        //Buffer
        final ByteBuffer buffer = ByteBuffer.allocateDirect(READER_BUFFER_BYTES);

        long validLocal = 0;
        long invalidLocal = 0;
        long totalLocal = 0;

        Worker(int id, Path csvPath, Range range, Path outDir) {
            this.id = id;
            this.csvPath = csvPath;
            this.range = range;
            this.outDir = outDir;
        }

        //Produces a list of temp files generated by this worker, for merging later
        @Override
        public List<Path> call() throws Exception {
            ArrayList<Path> producedTempFiles = new ArrayList<>();
            long timeStart = System.nanoTime();
            try (FileChannel ch = FileChannel.open(csvPath, StandardOpenOption.READ)) {
                InputStream base = Channels.newInputStream(ch.position(range.start));
                //what is the range of this worker?
                InputStream in = (range.length() > 0) ? new BoundedInputStream(base, range.length()) : base;
                try (BufferedReader br = new BufferedReader(new InputStreamReader(in), READER_BUFFER_BYTES)) {
                    String line;
                    long filePosition = range.start;

                    // Pseudo-code for CSV Parsing and TaxiRecord Creation
                    List<Classes.TaxiRecord> currentBatch = new ArrayList<>();
                    long currentBatchSize = 0;

                    // Initialize Kryo here
                    Kryo kryo = new Kryo();
                    kryo.register(Classes.TaxiRecord.class);
                    kryo.register(ArrayList.class);

                    while ((line = br.readLine()) != null) {
                        totalLocal++;
                        totalLines.incrementAndGet();
                        filePosition += line.length() + 1; // +1 for newline

                        Classes.TaxiRecord record = new Classes.TaxiRecord();
                        if (record.parse(line)) {
                            currentBatch.add(record);
                            long shallow = ClassLayout.parseInstance(record).instanceSize(); // object itself
                            long deep    = GraphLayout.parseInstance(record).totalSize();    // incl. referenced fields
                            System.out.printf("TaxiRecord shallow=%d B, deep=%d B%n", shallow, deep);
                            System.exit(1);
                            currentBatchSize++;

                            // Check if batch size exceeds the limit, then write to temp file
                            if (currentBatchSize >= RECORDS_PER_TEMP_FILE) {
                                producedTempFiles.add(writeBatchToTempFile(currentBatch, kryo));
                                currentBatch.clear();
                                currentBatchSize = 0;
                            }
                        } else {
                            if (invalidLineCount.get() < 10)
                                invalidLines[invalidLineCount.getAndIncrement()] = line;
                        }
                    }

                    // Write any remaining records in the batch to a temporary file
                    if (!currentBatch.isEmpty()) {
                        producedTempFiles.add(writeBatchToTempFile(currentBatch, kryo));
                    }

                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            }
            return producedTempFiles;
        }

        private Path writeBatchToTempFile(List<Classes.TaxiRecord> batch, Kryo kryo) throws IOException {
            batch.sort(Comparator.comparingDouble(r -> r.fare_amount));
            Path tempFilePath = Files.createTempFile(tempPrefix, tempSuffix);
            try (Output output = new Output(new FileOutputStream(tempFilePath.toFile()))) {
                // write the batch to the temp file in sub-batches
                for (int i = 0; i < batch.size(); i += RECORDS_PER_KRYO_SUB_BATCH) {
                    kryo.writeObject(output, new ArrayList<>(batch.subList(i, Math.min(i + RECORDS_PER_KRYO_SUB_BATCH, batch.size()))));
                }
            }
            return tempFilePath;
        }

        // File range
        public static class Range {
            public long start;
            public long end;

            public Range(long start, long end) {
                this.start = start;
                this.end = end;
            }

            public long length() {
                return end - start;
            }
        }
    }
}