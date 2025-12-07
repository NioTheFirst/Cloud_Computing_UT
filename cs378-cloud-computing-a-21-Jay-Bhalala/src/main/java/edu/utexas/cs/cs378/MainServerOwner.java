package edu.utexas.cs.cs378;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.KryoException;
import com.esotericsoftware.kryo.io.Input;

import edu.utexas.cs.cs378.Utils.Driverdata;
import edu.utexas.cs.cs378.Utils.DriverTotal;
import edu.utexas.cs.cs378.Utils.HourlyData;

import java.io.ByteArrayInputStream;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;

import java.net.ServerSocket;
import java.net.Socket;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;

/**
 * Machine 5 (Owner / Final node).
 * - Accepts one connection from reducer #3 (portNumber1) and one from reducer #4 (portNumber2).
 * - First page from each reducer is the HourlyData batch (Kryo objects back-to-back).
 * - Remaining pages are DriverTotal pages: [int count] + count x Kryo(DriverTotal).
 * - ACKs each received page with int(1).
 * - Outputs Task 1 (top 3 hours by avg $/ride) and Task 2 (top 10 drivers by $/min).
 */
public class MainServerOwner {

    // ---------- Optional: legacy Entry (unused here, kept if you reference elsewhere) ----------
    static class Entry {
        double total;
        HashSet<String> medallions = new HashSet<>();
        void add(double amount, String med) {
            total += amount;
            if (med != null && !med.isEmpty()) medallions.add(med);
        }
        int medCount() { return medallions.size(); }
    }

    // ---------- Kryo setup ----------
    private static final ThreadLocal<Kryo> KRYO = ThreadLocal.withInitial(() -> {
        Kryo k = new Kryo();
        // IMPORTANT: keep registration order consistent with the sender to avoid ID mismatches.
        // Your sender likely had these registered (or via a shared TL) *before* HourlyData/DriverTotal.
        k.register(Driverdata.class);
        k.register(ArrayList.class);
        k.register(HashSet.class);
        // Register the two payload types used on this channel:
        k.register(HourlyData.class);
        k.register(DriverTotal.class);
        return k;
    });

    // ---------- helpers/aggregates ----------
    static class DriverAgg {
        double totalEarnings;   // sum of totals
        double tripSecs;        // sum of trip seconds
        void add(double total, double secs) { totalEarnings += total; tripSecs += secs; }
    }

    // First batch is always hourly batch (no count; Kryo objects back-to-back)
    private static List<HourlyData> decodeHourlyBatch(byte[] bytes) {
        Kryo kryo = KRYO.get();
        ArrayList<HourlyData> out = new ArrayList<>();
        try (Input in = new Input(new ByteArrayInputStream(bytes))) {
            while (true) {
                try {
                    out.add(kryo.readObject(in, HourlyData.class));
                } catch (KryoException eof) {
                    break; // reached end of payload
                }
            }
        }
        return out;
    }

    // Rest are driver totals pages: [count (int)] + count x Kryo(DriverTotal)
    private static List<DriverTotal> decodeDriverTotalPage(byte[] pageBytes) throws IOException {
        Kryo kryo = KRYO.get();

        ByteArrayInputStream bais = new ByteArrayInputStream(pageBytes);
        DataInputStream din = new DataInputStream(bais);
        int count = din.readInt();                // written with DataOutputStream on sender

        ArrayList<DriverTotal> out = new ArrayList<>(count);
        try (Input in = new Input(bais)) {        // continue reading from same position
            for (int i = 0; i < count; i++) {
                out.add(kryo.readObject(in, DriverTotal.class));
            }
        }
        return out;
    }

    // ---------- main (owner / machine #5) ----------
    static int portNumber1;  // reducer #3
    static int portNumber2;  // reducer #4
    static int machineId;

    public static void main(String[] args) {
        if (args.length > 2) {
            portNumber1 = Integer.parseInt(args[0]);
            portNumber2 = Integer.parseInt(args[1]);
            machineId   = Integer.parseInt(args[2]);
            System.out.println("Using port number for reducer 1: " + portNumber1);
            System.out.println("Using port number for reducer 2: " + portNumber2);
            System.out.println("Using machine id " + machineId);
        } else {
            System.err.println("Usage: MainServerOwner <port number 1> <port number 2> <machine id>");
            System.exit(1);
            return;
        }

        // final aggregates
        HourlyData[] hourlyTotals = new HourlyData[24];
        for (int i = 0; i < 24; i++) hourlyTotals[i] = new HourlyData(i, 0.0, 0.0);

        final Map<String, DriverAgg> reduce = new HashMap<>(1 << 20);
        final Object hourlyLock = new Object();
        final Object driverLock = new Object();
        final long[] totalReceivedItems = new long[1];

        try (
            ServerSocket reducerServer1Socket = new ServerSocket(portNumber1);
            ServerSocket reducerServer2Socket = new ServerSocket(portNumber2)
        ) {
            System.out.println("Owner is running on ports " + portNumber1 + " and " + portNumber2);

            // ---- Reducer #3 ----
            System.out.println("Waiting for reducer 1 (#3) connection ... ");
            Socket reducerClient1Socket = reducerServer1Socket.accept();
            System.out.println("Reducer 1 (#3) connected.");

            final DataInputStream  ownerDis1 = new DataInputStream(new BufferedInputStream(reducerClient1Socket.getInputStream(), 1 << 20));
            final DataOutputStream ownerDos1 = new DataOutputStream(new BufferedOutputStream(reducerClient1Socket.getOutputStream(), 1 << 20));
            int clientAck1 = ownerDis1.readInt();
            if (clientAck1 != Utils.clientAck) {
                System.err.println("Client Ack from reducer 1 (#3) invalid: " + clientAck1);
                System.exit(1);
            }
            ownerDos1.writeInt(Utils.serverAck);
            ownerDos1.flush();

            // ---- Reducer #4 ----
            System.out.println("Waiting for reducer 2 (#4) connection ... ");
            Socket reducerClient2Socket = reducerServer2Socket.accept();
            System.out.println("Reducer 2 (#4) connected.");

            final DataInputStream  ownerDis2 = new DataInputStream(new BufferedInputStream(reducerClient2Socket.getInputStream(), 1 << 20));
            final DataOutputStream ownerDos2 = new DataOutputStream(new BufferedOutputStream(reducerClient2Socket.getOutputStream(), 1 << 20));
            int clientAck2 = ownerDis2.readInt();
            if (clientAck2 != Utils.clientAck) {
                System.err.println("Client Ack from reducer 2 (#4) invalid: " + clientAck2);
                System.exit(1);
            }
            ownerDos2.writeInt(Utils.serverAck);
            ownerDos2.flush();

            System.out.println("Owner is hearing from reducers on ports " + portNumber1 + " and " + portNumber2);

            // ---- Worker threads: one per reducer ----
            Thread worker1 = new Thread(() -> handleReducerStream(ownerDis1, ownerDos1, hourlyTotals, hourlyLock, reduce, driverLock, totalReceivedItems), "owner-worker-3");
            Thread worker2 = new Thread(() -> handleReducerStream(ownerDis2, ownerDos2, hourlyTotals, hourlyLock, reduce, driverLock, totalReceivedItems), "owner-worker-4");

            worker1.start();
            worker2.start();
            worker1.join();
            worker2.join();

            // close sockets/streams
            ownerDis1.close(); ownerDos1.close(); reducerClient1Socket.close();
            ownerDis2.close(); ownerDos2.close(); reducerClient2Socket.close();

            // ---- Print results ----

            // Task 1: top-3 hours by average earnings per ride
            class HRes { int h; double avg; double sum; double cnt; }
            PriorityQueue<HRes> hq = new PriorityQueue<>(3, Comparator.comparingDouble(hr -> hr.avg));
            for (int h = 0; h < 24; h++) {
                HourlyData t = hourlyTotals[h];
                if (t.getRideCount() > 0.0) {
                    HRes r = new HRes();
                    r.h = h;
                    r.sum = t.getTotalEarnings();
                    r.cnt = t.getRideCount();
                    r.avg = r.sum / r.cnt;
                    hq.offer(r);
                    if (hq.size() > 3) hq.poll();
                }
            }
            List<HRes> topH = new ArrayList<>();
            while (!hq.isEmpty()) topH.add(hq.poll());
            Collections.reverse(topH);
            System.out.println("Top 3 hours by Avg$/Ride:");
            for (HRes r : topH) {
                System.out.printf("Hour %02d  avg=%.6f  total=%.2f  rides=%.0f%n", r.h, r.avg, r.sum, r.cnt);
            }

            // Task 2: top-10 drivers by dollars per minute
            class DRes { String drv; double dpm; double sum; double secs; }
            PriorityQueue<DRes> dq = new PriorityQueue<>(10, Comparator.comparingDouble(dr -> dr.dpm));
            for (Map.Entry<String, DriverAgg> e : reduce.entrySet()) {
                DriverAgg a = e.getValue();
                if (a.tripSecs > 0.0) {
                    DRes r = new DRes();
                    r.drv = e.getKey();
                    r.sum = a.totalEarnings;
                    r.secs = a.tripSecs;
                    r.dpm = r.sum / (r.secs / 60.0);
                    dq.offer(r);
                    if (dq.size() > 10) dq.poll();
                }
            }
            List<DRes> topD = new ArrayList<>();
            while (!dq.isEmpty()) topD.add(dq.poll());
            Collections.reverse(topD);
            System.out.println("Top 10 drivers by $/min:");
            for (DRes r : topD) {
                System.out.printf("(%s, $/min=%.6f, total=%.2f, secs=%.0f)%n", r.drv, r.dpm, r.sum, r.secs);
            }

            System.out.printf("Owner received total items: %,d%n", totalReceivedItems[0]);

        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    // ---- per-reducer receiver ----
    private static void handleReducerStream(
        DataInputStream dis, DataOutputStream dos,
        HourlyData[] hourlyTotals, Object hourlyLock,
        Map<String, DriverAgg> reduce, Object driverLock,
        long[] totalReceivedItems
    ) {
        try {
            boolean decodedHourlyBatch = false;
            while (true) {
                int hasData = dis.readInt();
                if (hasData != 1) break; // 0=end
                int pageLen = dis.readInt();
                byte[] page = new byte[pageLen];
                dis.readFully(page);

                if (!decodedHourlyBatch) {
                    List<HourlyData> hourlyData = decodeHourlyBatch(page);
                    int totalRuns = 0;
                    synchronized (hourlyLock) {
                        for (HourlyData hd : hourlyData) {
                            int h = hd.getHour();
                            double rides = hd.getRideCount();
                            if (h >= 0 && h < 24 && rides > 0.0 && !Double.isNaN(rides)) {
                                HourlyData t = hourlyTotals[h];
                                t.setTotalEarnings(t.getTotalEarnings() + hd.getTotalEarnings());
                                t.setRideCount(t.getRideCount() + rides);
                            }
                            totalRuns += rides;
                        }
                        
                    }
                    System.out.println("[Reducer " + machineId + "] Hourly batch processed. Total rides in batch: " + totalRuns);
                    decodedHourlyBatch = true;
                    dos.writeInt(1); dos.flush(); // ACK
                    continue;
                }

                List<DriverTotal> items = decodeDriverTotalPage(page);
                synchronized (driverLock) {
                    for (DriverTotal d : items) {
                        if (d == null) continue;
                        String drv = d.getHack();     // NOTE: Utils.DriverTotal#getHack()
                        if (drv == null || drv.isEmpty()) continue;
                        DriverAgg agg = reduce.get(drv);
                        if (agg == null) { agg = new DriverAgg(); reduce.put(drv, agg); }
                        agg.add(d.getTotal(), d.getSecs()); // NOTE: getTotal(), getSecs()
                    }
                    totalReceivedItems[0] += items.size();
                }
                dos.writeInt(1); dos.flush(); // ACK
            }
        } catch (IOException e) {
            e.printStackTrace();
        }
    }
}
