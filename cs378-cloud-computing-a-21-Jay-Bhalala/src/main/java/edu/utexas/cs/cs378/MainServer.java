package edu.utexas.cs.cs378;
import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.io.Input;
import edu.utexas.cs.cs378.Utils.Driverdata;

import java.io.ByteArrayInputStream;
import java.text.DecimalFormat;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Comparator;
import java.util.Collections;
import java.io.BufferedReader;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;

public class MainServer {
	static public int portNumber = 33333;

	// AI generated class
	static class Entry {
		double total;
		HashSet<String> medallions = new HashSet<>();
		void add(double amount, String med) {
			total += amount;
			if (med != null && !med.isEmpty())
				medallions.add(med);
		}
		int medCount() {
			return medallions.size();
		}
	}

	// set up Kryo
	private static final ThreadLocal<Kryo> KRYO = ThreadLocal.withInitial(() -> {
		Kryo k = new Kryo();
		k.register(Driverdata.class);
		k.register(ArrayList.class);
		k.register(HashSet.class);
		return k;
	});

	// AI generated function
	private static List<Driverdata> decodePage(byte[] pageBytes) {
		Kryo kryo = KRYO.get();
		try (Input in = new Input(new ByteArrayInputStream(pageBytes))) {
			int count = in.readInt(true);
			ArrayList<Driverdata> out = new ArrayList<>(count);
			for (int i = 0; i < count; i++) {
				out.add(kryo.readObject(in, Driverdata.class));
			}
			return out;
		}
	}

	/**
	 * A main method to run examples.
	 *
	 * @param args not used
	 */
	public static void main(String[] args) {


		if (args.length > 0) {
			System.err.println("Usage: MainServer <port number>");
			portNumber = Integer.parseInt(args[0]);
		}

		HashMap<String, Entry> reduce = new HashMap<>(1 << 20);
		long totalReceivedItems = 0L;

		ServerSocket serverSocket;
		Socket clientSocket;
		PrintWriter out = null;
		BufferedReader in = null;

		try {
			serverSocket = new ServerSocket(portNumber);
			System.out.println("Server is running on port number " + portNumber);

			System.out.println("Waiting for client connection ... ");

			clientSocket = serverSocket.accept();

			DataInputStream dis = new DataInputStream(new java.io.BufferedInputStream(clientSocket.getInputStream(), 1 << 20));
			DataOutputStream dos = new DataOutputStream(new java.io.BufferedOutputStream(clientSocket.getOutputStream(), 1 << 20));
			System.out.println("Server is hearing on port " + portNumber);
			int hasData; 
			
			
			while(true) {
				hasData = dis.readInt();
				if (hasData==1) {
					int pageLen = dis.readInt();
					byte[] page = new byte[pageLen];
					dis.readFully(page);
					List<Driverdata> items = decodePage(page);
					for (Driverdata d : items) {
						if (d == null)
							continue;
						if (d.getHack().isEmpty())
							continue;
						if (d.getHack() == null)
							continue;
						Entry entr = reduce.get(d.getHack());
						if (entr == null) {
							entr = new Entry();
							reduce.put(d.getHack(), entr);
						}
						entr.add(d.getTotal(), d.getMed());
					}
					totalReceivedItems += items.size();
					dos.writeInt(1);
					dos.flush();
		
				} else {
					break;				
				}
			}

			System.out.println("Server received total items: " + totalReceivedItems);

			// PriorityQueue definition below AI generated
			PriorityQueue<Map.Entry<String, Entry>> pq = new PriorityQueue<>(11, new Comparator<Map.Entry<String, Entry>>() {
				@Override public int compare(Map.Entry<String, Entry> a, Map.Entry<String, Entry> b) {
					return Double.compare(a.getValue().total, b.getValue().total);
				}
			});

			for (Map.Entry<String, Entry> e : reduce.entrySet()) {
				pq.offer(e);
				if (pq.size() > 10) pq.poll();
			}
			ArrayList<Map.Entry<String, Entry>> top = new ArrayList<>();
			while (!pq.isEmpty())
				top.add(pq.poll());
			Collections.reverse(top);
			for (Map.Entry<String, Entry> e : top) {
				System.out.printf("(%s, %d, %s)%n", e.getKey(), e.getValue().medCount(), new DecimalFormat("0.00").format(e.getValue().total));
			}



		} catch (IOException e) {
			e.printStackTrace();
		}

	}

	
	

}