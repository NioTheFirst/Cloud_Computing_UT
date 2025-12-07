package edu.utexas.cs.cs378;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;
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
import java.util.HashMap;
import java.util.List;
import java.util.Map;



// Machine 3 and Machine 4
public class MainServerReducers {
    static public int portNumber = 33333;
    static public int machineId = 0;

    public static int ownerPortNumber = 33335;
    public static String ownerHostName = "localhost";

    private static Socket ownerSocket;

    // Kryo
    private static final ThreadLocal<Kryo> KRYO = ThreadLocal.withInitial(() -> {
        Kryo k = new Kryo();
        // keep registration order aligned with peers
        k.register(Driverdata.class);
        k.register(ArrayList.class);
        k.register(java.util.HashSet.class);
        k.register(HourlyData.class);
        k.register(DriverTotal.class);
        return k;
    });

    // Mapper→Reducer page (count + Driverdata[])
    private static List<Driverdata> decodePage(byte[] pageBytes) {
        Kryo kryo = KRYO.get();
        try (Input in = new Input(new ByteArrayInputStream(pageBytes))) {
            int count = in.readInt(true);
            ArrayList<Driverdata> out = new ArrayList<>(count);
            for (int i = 0; i < count; i++) out.add(kryo.readObject(in, Driverdata.class));
            return out;
        }
    }

    public static void main(String[] args) {
        if (args.length >= 4) {
            machineId       = Integer.parseInt(args[0]);  // 3 or 4
            if (machineId < 3 || machineId > 4) {
                System.err.println("Machine id should be 3 or 4");
                System.exit(1);
            }
            portNumber      = Integer.parseInt(args[1]);  // reducer listen
            ownerHostName   = args[2];                    // owner host
            ownerPortNumber = Integer.parseInt(args[3]);  // owner port
        } else {
            System.err.println("Usage: MainServerReducers <machine id> <port> <owner host> <owner port>");
            System.exit(1);
        }

        // Per-ride aggregates (correct!)
        // hour -> [sumTotal, rideCount]
        HashMap<Integer, double[]> hourlyData = new HashMap<>();
        // driver -> [sumTotal, sumTripSecs]
        HashMap<String, double[]> driverData = new HashMap<>();

        long tripCounter = 0;

        try (
            // connect to owner first
            Socket owner = (ownerSocket = new Socket(ownerHostName, ownerPortNumber));
            DataOutputStream ownerDos = new DataOutputStream(new BufferedOutputStream(owner.getOutputStream(), 1 << 20));
            DataInputStream  ownerDis = new DataInputStream(new BufferedInputStream(owner.getInputStream(), 1 << 20));

            // then listen for mapper
            ServerSocket serverSocket = new ServerSocket(portNumber)
        ) {
            System.out.printf("[Reducer %d] Connected to owner %s:%d%n", machineId, ownerHostName, ownerPortNumber);
            // handshake with owner
            ownerDos.writeInt(Utils.clientAck); ownerDos.flush();
            int ack = ownerDis.readInt();
            if (ack != Utils.serverAck) throw new IOException("Owner ack invalid: " + ack);

            System.out.printf("[Reducer %d] Listening on %d%n", machineId, portNumber);
            Socket mapperSock = serverSocket.accept();
            System.out.printf("[Reducer %d] Mapper connected%n", machineId);

            try (DataInputStream dis = new DataInputStream(new BufferedInputStream(mapperSock.getInputStream(), 1 << 20));
                 DataOutputStream dos = new DataOutputStream(new BufferedOutputStream(mapperSock.getOutputStream(), 1 << 20))) {

                // handshake with mapper
                int mAck = dis.readInt();
                if (mAck != Utils.clientAck) throw new IOException("Mapper ack invalid: " + mAck);
                dos.writeInt(Utils.serverAck); dos.flush();

                // === PRODUCER: decode each page and aggregate per trip ===
                while (true) {
                    int tag = dis.readInt();       // 1=data, 0=end
                    if (tag != 1) break;
                    int len = dis.readInt();
                    byte[] page = new byte[len];
                    dis.readFully(page);

                    List<Driverdata> items = decodePage(page);
                    for (Driverdata d : items) {
                        if (d == null) continue;
                        String drv = d.getHack();
                        if (drv == null || drv.isEmpty()) continue;

                        // per-hour (PER RIDE)
                        int h = d.getHour();
                        if (0 <= h && h < 24) {
                            double[] hs = hourlyData.getOrDefault(h, new double[]{0.0, 0.0});
                            hs[0] += d.getTotal();
                            hs[1] += 1.0;                       // one ride
                            hourlyData.put(h, hs);
                        }

                        // per-driver (PER RIDE)
                        double[] ds = driverData.getOrDefault(drv, new double[]{0.0, 0.0});
                        ds[0] += d.getTotal();
                        ds[1] += d.getSecs();
                        driverData.put(drv, ds);

                        tripCounter++;
                    }

                    // ACK this mapper page
                    dos.writeInt(1); dos.flush();
                }
            }

            System.out.printf("[Reducer %d] Final processed trips: %,d%n", machineId, tripCounter);

            // === SEND FIRST: hourly batch (always send a page, even if empty) ===
            Kryo kryo = KRYO.get();
            java.io.ByteArrayOutputStream baos = new java.io.ByteArrayOutputStream();
            Output kout = new Output(new java.io.DataOutputStream(baos));  // fresh Output
            int sentHourlyObjs = 0;
            for (int h = 0; h < 24; h++) {
                double[] hs = hourlyData.get(h);
                if (hs == null) continue;
                double sum = hs[0], cnt = hs[1];
                if (cnt <= 0.0) continue;
                kryo.writeObject(kout, new HourlyData(h, sum, cnt));
                sentHourlyObjs++;
            }
            kout.flush();
            byte[] hourlyBytes = baos.toByteArray();  // may be zero-length if no hours
            ownerDos.writeInt(1);
            ownerDos.writeInt(hourlyBytes.length);
            ownerDos.write(hourlyBytes);
            ownerDos.flush();
            // read ACK for hourly page
            int ackHourly = ownerDis.readInt();
            if (ackHourly != 1) throw new IOException("Owner hourly ACK invalid: " + ackHourly);
            System.out.printf("[Reducer %d] Sent hourly page (%d hours)%n", machineId, sentHourlyObjs);

            // === SEND NEXT: driver totals in pages [count][objects…] ===
            ArrayList<DriverTotal> driverList = new ArrayList<>(driverData.size());
            for (Map.Entry<String, double[]> e : driverData.entrySet()) {
                driverList.add(new DriverTotal(e.getKey(), e.getValue()[0], e.getValue()[1]));
            }

            final int PAGE = 1000;
            for (int i = 0; i < driverList.size(); i += PAGE) {
                int end = Math.min(i + PAGE, driverList.size());
                List<DriverTotal> page = driverList.subList(i, end);

                baos.reset();
                java.io.DataOutputStream dataOut = new java.io.DataOutputStream(baos);
                dataOut.writeInt(page.size());                 // count header
                Output kout2 = new Output(dataOut);            // new Output on new BAOS
                for (DriverTotal dt : page) kryo.writeObject(kout2, dt);
                kout2.flush();

                byte[] bytes = baos.toByteArray();
                ownerDos.writeInt(1);
                ownerDos.writeInt(bytes.length);
                ownerDos.write(bytes);
                ownerDos.flush();

                int ackPage = ownerDis.readInt();
                if (ackPage != 1) throw new IOException("Owner driver ACK invalid: " + ackPage);
            }

            // EOF
            ownerDos.writeInt(0);
            ownerDos.flush();
            System.out.printf("[Reducer %d] Sent all driver pages%n", machineId);

        } catch (IOException e) {
            e.printStackTrace();
        }
    }
}
