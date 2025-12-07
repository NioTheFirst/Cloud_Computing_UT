package edu.utexas.cs.cs378;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.KryoException;
import com.esotericsoftware.kryo.io.Input;

import java.io.BufferedWriter;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.PriorityQueue;

public class ExternalSorter {

    /** Reader that streams sub-batches from a temp file and exposes one-record-at-a-time. */
    static class RecordReader implements Comparable<RecordReader>, AutoCloseable {
        private final Kryo kryo;
        private final Input input;
        private final Path filePath;

        private Iterator<Classes.TaxiRecord> it;   // iterator over current sub-batch
        private Classes.TaxiRecord next;           // next record ready to consume

        RecordReader(Path filePath, Kryo kryoInstance) throws Exception {
            this.filePath = filePath;
            this.kryo = kryoInstance;
            this.input = new Input(new FileInputStream(filePath.toFile()));
            this.next = loadNext();
        }

        private Classes.TaxiRecord loadNext() throws Exception {
            while (true) {
                if (it != null && it.hasNext()) {
                    return it.next();
                }
                // drop the finished sub-batch for GC
                it = null;

                if (input.end()) return null;

                try {
                    @SuppressWarnings("unchecked")
                    ArrayList<Classes.TaxiRecord> subBatch = kryo.readObject(input, ArrayList.class);
                    if (subBatch == null || subBatch.isEmpty()) continue;
                    it = subBatch.iterator();
                    // loop returns first element on next iteration
                } catch (KryoException e) {
                    // likely EOF/underflow; stop this reader
                    return null;
                }
            }
        }

        boolean hasNext() { return next != null; }
        Classes.TaxiRecord peek() { return next; }

        Classes.TaxiRecord readNext() throws Exception {
            Classes.TaxiRecord cur = next;
            next = loadNext();
            return cur;
        }

        @Override
        public int compareTo(RecordReader other) {
            int c = this.peek().fare_amount.compareTo(other.peek().fare_amount);
            if (c != 0) return c;
            // tie-break to keep the ordering total for the PQ
            return System.identityHashCode(this) - System.identityHashCode(other);
        }

        @Override
        public void close() throws IOException {
            input.close();
        }
    }

    /** K-way merge of sorted temp files into a single sorted text file. */
    public static void mergeSortedFiles(List<Path> tempFiles, Path outputPath) throws Exception {
        Kryo kryo = new Kryo();
        kryo.register(Classes.TaxiRecord.class);
        kryo.register(ArrayList.class);
        // If you don't need reference tracking, this reduces overhead a bit:
        // kryo.setReferences(false);

        PriorityQueue<RecordReader> pq = new PriorityQueue<>(Math.max(1, tempFiles.size()));

        for (Path temp : tempFiles) {
            try {
                RecordReader r = new RecordReader(temp, kryo);
                if (r.hasNext()) {
                    pq.offer(r);
                } else {
                    r.close();
                }
            } catch (IOException ioe) {
                System.err.println("Error opening temp file " + temp + ": " + ioe.getMessage());
            }
        }

        if (outputPath.getParent() != null) {
            Files.createDirectories(outputPath.getParent());
        }

        try (BufferedWriter out = Files.newBufferedWriter(
                outputPath, StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING)) {

            while (!pq.isEmpty()) {
                RecordReader r = pq.poll();
                Classes.TaxiRecord rec = r.readNext();
                if (rec != null) {
                    out.write(rec.toString());
                    out.write('\n');
                }
                if (r.hasNext()) {
                    pq.offer(r);
                } else {
                    r.close();
                }
            }
        }

        // Best-effort cleanup of temps
        for (Path temp : tempFiles) {
            try { Files.deleteIfExists(temp); } catch (IOException ignore) {}
        }
    }
}
