package edu.utexas.cs.cs378;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.io.Output;
import com.esotericsoftware.kryo.io.Input;

import java.io.*;
import java.net.Socket;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

import edu.utexas.cs.cs378.Utils.Driverdata;  // Driver class. We made this serializable w/ kryo s.t. we can fit more things in less space.
                                              // May not be needed tho

//USAGE: machines 1 and 2. These will connect to machines 3 and 4, respectively, which run MainServerReducers.

public class MainClientMappers {

    // -------- config --------
    static final int PAGE_ENTRIES      = 25_000;  // entries per serialized page. This is a small, conservative amount
    static final int PRODUCER_BATCH_SZ = 25_000;  // lines read per producer batch. This is a small amount.
    static final int BATCH_QUEUE_CAP   = 8;       // how many 25k-line batches we can buffer
    static final int SEND_QUEUE_CAP    = 128;     // how many serialized pages to buffer, Ideally we will be sending and sending, so this won't fill up.
    static final int WORKERS           = 2;       // 2 cores

    public static int    portNumber = 33333;
    public static String hostName   = "localhost"; //for testing purposes, in real run, we pass in ip of server.

    private static Socket mySocket;

    private static int extractHour(String arriv) {
        // if (arriv != null && arriv.length() >= 8) {
        //     try {
        //         String time = arriv.trim().split(" ")[1];
        //         String hourStr = time.split(":")[0];
        //         int hour = Integer.parseInt(hourStr);
        //         return (hour >= 0 && hour <= 23) ? hour : -1;
        //     } catch (Exception e) {
        //         return -1;
        //     }
        // }
        // return -1;
        System.out.println("Extracting hour from: '" + arriv + "'");
        if (arriv == null) return -1;
        String s = arriv.trim();

        // Fast path: expect a space at index 10 and HH at 11..12
        if (s.length() >= 13 && s.charAt(10) == ' ') {
            char c1 = s.charAt(11), c2 = s.charAt(12);
            if (Character.isDigit(c1) && Character.isDigit(c2)) {
                int h = (c1 - '0') * 10 + (c2 - '0');
                System.out.println("Extracted hour: " + h);
                return (h >= 0 && h <= 23) ? h : -1;
            }
        }

        // Fallback: split on whitespace then colon
        try {
            String[] parts = s.split("\\s+");
            if (parts.length >= 2) {
                String[] t = parts[1].split(":");
                if (t.length >= 1) {
                    int h = Integer.parseInt(t[0]);
                    return (h >= 0 && h <= 23) ? h : -1;
                }
            }
        } catch (Exception ignore) {}

        return -1;
    }

    public static void main(String[] args) {
        String inputFileBz2  = "/home/itsnio/taxi-data-sorted-small.csv.bz2";
        String outputFileCsv = "/home/itsnio/taxi-data-sorted-small.csv";

        int machineId = 0; //default machine id

        if (args.length >= 4) {
            // Usage: MainClient <hostname> <port> <path/to/file.csv.bz2> [decompressed.csv]
            machineId    = Integer.parseInt(args[0]);  // machine id (should be 1, 2)
            if(machineId < 1 || machineId > 2){
                System.err.println("Machine id should be 1 or 2");
                System.exit(1);
            }
            hostName     = args[1];
            System.out.printf("%s\n", hostName);        // Debug
            portNumber   = Integer.parseInt(args[2]);
            System.out.printf("%d\n", portNumber);      // Debug
            inputFileBz2 = args[3];
            if (args.length >= 5) outputFileCsv = args[4];
            System.out.printf("Input: %s, Output: %s\n", inputFileBz2, outputFileCsv); // Debug
        } else{
            System.err.println("Usage: MainClient <machine id> <hostname> <port> <path/to/file.csv.bz2> [decompressed.csv]");
            System.exit(1);
        }

        try {
            // 1) Decompress if not decompressed, also print 5 errs
            Decompress.decompressBz2(inputFileBz2, outputFileCsv);
            Path outputPath = Paths.get(outputFileCsv);
            //Utils.print5Err(outputPath);      // Not good. May cause server to lag out. Let's comment this out for now.

            final String outputFileCsvLocal = outputFileCsv;

            // 2) Connect socket. (Copied from defualt code)
            mySocket = new Socket(hostName, portNumber);
            System.out.println("[Client " + machineId + "] Connected to " + hostName + ":" + portNumber);

            //send Ack (Util.clientAck) bz
            final DataOutputStream dos = new DataOutputStream(new BufferedOutputStream(mySocket.getOutputStream(), 1 << 20));
            dos.writeInt(Utils.clientAck);
            dos.flush();
            //wait for Ack (Util.serverAck)
            final DataInputStream  dis = new DataInputStream(new BufferedInputStream(mySocket.getInputStream(),  1 << 20));
            int ack = dis.readInt();
            if (ack != Utils.serverAck) {
                System.err.println("Invalid server Ack: " + ack);
                System.exit(1);
            }
            System.out.println("[Client " + machineId + "] Ack from server received");

            //final DataOutputStream dos = new DataOutputStream(new BufferedOutputStream(mySocket.getOutputStream(), 1 << 20));

            // 3) Queues & flags. Need to be atomic s.t. we can multithread
            final ArrayBlockingQueue<List<String>> lineBatchQ = new ArrayBlockingQueue<List<String>>(BATCH_QUEUE_CAP);
            final ArrayBlockingQueue<byte[]>       sendQ      = new ArrayBlockingQueue<byte[]>(SEND_QUEUE_CAP);
            final AtomicBoolean doneReading = new AtomicBoolean(false); // Are we don reading?
            final AtomicBoolean workersDone = new AtomicBoolean(false); //Are we done writing?

            // 4) Shared page accumulator (serializes pages with Kryo)
            final PageAccumulator pageAcc = new PageAccumulator(PAGE_ENTRIES, sendQ);

            // 5) Producer: read up to 25k lines per batch per  lineBatchQ
            // Producer consumer queue. The idea is that the server will pick up and run this thread, while doing the other things s.t. we won't get stalled.
            Thread producer = new Thread(new Runnable() {
                @Override public void run() {
                //read batch size
                try (BufferedReader br = new BufferedReader(new FileReader(outputFileCsvLocal), 1 << 20)) {
                        while (true) {
                                ArrayList<String> batch = new ArrayList<>(); //read a batch
                                String line;
                                for (int i = 0; i < PRODUCER_BATCH_SZ; i++) {
                                        line = br.readLine();
                                        if (line == null) break;
                                        batch.add(line);
                                }
                                if (batch.isEmpty()) break; //nothing to batch
                                lineBatchQ.put(batch);
                                if (batch.size() < PRODUCER_BATCH_SZ) break;  //this means we have finished, and the last added batch is the remainder
                        }
                } catch (Exception e) {
                    e.printStackTrace();
                } finally {
                    doneReading.set(true);
                }
            }
        }, "producer");


            // 6) Workers: take a whole batch, validate each line, build Driverdata, append to pageAcc
            Runnable workerTask = new Runnable() {
                public void run() {
                    while (!doneReading.get() || !lineBatchQ.isEmpty()) {
                        List<String> batch = null;
                        try {
                            batch = lineBatchQ.poll(100, TimeUnit.MILLISECONDS); //look at the head and wait
                            if (batch == null) continue;

                            for (int i = 0; i < batch.size(); i++) {
                                String line = batch.get(i);

                                // Confirms if line is valid. This is part of the map.
                                if (!Utils.validCheck(line)) continue;

                                Driverdata item = parseMe(line);
                                if (item != null) pageAcc.add(item); // accumulator collects the work of these workers and adds them.
                            }
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            break;
                        } catch (Exception ignore) {
                        }
                    }
                }
            };

            // 7) Sender: send serialized pages, wait for ACK=1; send 0 at end.
            // This is a typical send/ack thing in sockets. The socket must acknoledge it has recieved the data, or else the send is a failure.
            Thread sender = new Thread(new Runnable() {
                public void run() {
                    try {
                        while (!workersDone.get() || !sendQ.isEmpty()) {
                            byte[] page = sendQ.poll(100, TimeUnit.MILLISECONDS);
                            if (page == null) continue;

                            dos.writeInt(1); //flag
                            dos.writeInt(page.length); //length of page
                            dos.write(page); //data of page
                            dos.flush(); //make sure everything is out

                            // Wait for server ACK (int 1)
                            while (true) {
                                int ack = dis.readInt();
                                if (ack == 1) break;
                                Thread.sleep(10);
                            }
                        }
                        dos.writeInt(0);
                        dos.flush();
                    } catch (Exception e) {
                        e.printStackTrace();
                    }
                }
            }, "sender");

            // 8) Start threads. 4 threads total: produces, 2x workers, sender. In hindsight, maybe only one worker would be better since it is less contention. This is an artifact from p1, where we only had 2 workers.
            producer.start();
            List<Thread> workers = new ArrayList<Thread>(WORKERS);
            for (int i = 0; i < WORKERS; i++) {
                Thread t = new Thread(workerTask, "worker-" + i);
                t.start();
                workers.add(t);
            }
            sender.start();

            // 9) Join, flush tail, signal done, close
            producer.join();
            for (Thread t : workers) t.join();
            pageAcc.flushIfNotEmpty();      // serialize & queue the final partial page (if any)
            workersDone.set(true);
            sender.join();

            dis.close();
            dos.close();
            mySocket.close();
            System.out.println("[Client] Done.");
        } catch (IOException e) {
            e.printStackTrace();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // parse a Diverdata from a line
    private static Driverdata parseMe(String line) {
        String[] f = line.split(",", -1);
        if (f.length < 17) return null; //we do another sanity check here, just incase utils fails
        String med  = f[0].trim();
        String hack = f[1].trim();
        if (med.length() == 0 || hack.length() == 0) return null;
        try {
            // pickup date and time
            int hour = extractHour(f[2].trim());
            int secs = Integer.parseInt(f[4].trim());
            double total = Double.parseDouble(f[16].trim());
            return new Driverdata(hack, med, total, secs, hour);
        } catch (NumberFormatException nfe) {
            return null;
        }
    }

    // Accumulator. This class colelcts the data and serializes it on send when capcity is reached.
    static class PageAccumulator {
        private final int capacity;
        private final ArrayList<Driverdata> pageBuffer;   //internal buffer for pages
        private final ArrayBlockingQueue<byte[]> blockingOutQ; //ready and serialized pages that can be sent out into the wild

        PageAccumulator(int capacity, ArrayBlockingQueue<byte[]> blockingOutQ) {
            this.capacity = capacity;
            this.pageBuffer = new ArrayList<Driverdata>(capacity);
            this.blockingOutQ = blockingOutQ;
        }

        // called by workers; when buf hits capacity, we serialize and enqueue to sendQ
        synchronized void add(Driverdata item) {
            pageBuffer.add(item);
            if (pageBuffer.size() >= capacity) {
                byte[] page = PageSerializer.serializePage(pageBuffer); //object for the page. we should add this to Utils...
                enqueue(page);
                pageBuffer.clear();
            }
        }

        // called after workers finish to flush a non-full page
        synchronized void flushIfNotEmpty() {
            if (!pageBuffer.isEmpty()) {
                byte[] page = PageSerializer.serializePage(pageBuffer);
                enqueue(page);
                pageBuffer.clear();
            }
        }

        private void enqueue(byte[] page) {
            try { blockingOutQ.put(page); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
    }

    // Page object
    public static final class PageSerializer {
        private static final ThreadLocal<Kryo> KRYO = new ThreadLocal<Kryo>() {
            @Override protected Kryo initialValue() {
                Kryo k = new Kryo();
                k.register(Driverdata.class);   //Data object
                k.register(ArrayList.class);    //Arraylists
                k.register(HashSet.class);      //Hashsets
                return k;
            }
        };

        // Serialize a list of Driverdata into one page blob.
        public static byte[] serializePage(List<Driverdata> items) {
            Kryo kryo = KRYO.get();
            ByteArrayOutputStream baos = new ByteArrayOutputStream(Math.max(1 << 20, items.size() * 24));
            Output out = new Output(baos);
            try {
                out.writeInt(items.size(), true);     // [count]
                for (Driverdata di : items) {
                    kryo.writeObject(out, di);        // [objects...]
                }
                out.flush();
                return baos.toByteArray();
            } finally {
                try { out.close(); } catch (Exception ignore) {}  //kill exceptions
                try { baos.close(); } catch (Exception ignore) {}
            }
        }

        // Deserialize a page. Used for debugging
        public static List<Driverdata> deserializePage(byte[] pageBytes) {
            Kryo kryo = KRYO.get();
            Input in = new Input(new ByteArrayInputStream(pageBytes));
            ArrayList<Driverdata> outList = new ArrayList<Driverdata>();
            try {
                int count = in.readInt(true);
                outList.ensureCapacity(count);
                for (int i = 0; i < count; i++) {
                    Driverdata di = kryo.readObject(in, Driverdata.class);
                    outList.add(di);
                }
                return outList;
            } finally {
                try { in.close(); } catch (Exception ignore) {}
            }
        }
    }
}
