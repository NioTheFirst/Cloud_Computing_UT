
package edu.utexas.cs.cs378;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;

public class MainClient {

	static public int portNumber = 33333;
	static public String hostName = "localhost";

	static public int batchSize = 4000;
	private static Socket mySocket;

	/**
	 * A main method to run examples.
	 *
	 * @param args not used
	 */
	public static void main(String[] args) {
		String inputFile = "/home/itsnio/taxi-data-sorted-small.csv.bz2";
	      	String outputFile = "/home/itsnio/taxi-data-sorted-small.csv";

		if (args.length > 2) {
			System.err.println("Usage: MainClient <BatchSize> <hostname> <port number> ");
			batchSize = Integer.parseInt(args[0]);
			hostName = args[1];
			portNumber = Integer.parseInt(args[2]);
		}

		try {
			Decompress.decompressBz2(inputFile, outputFile);
			Path outputPath = Paths.get(outputFile);
			Utils.print5Err(outputPath);
			mySocket = new Socket(hostName, portNumber);
			System.out.println("Waiting for client connection ... ");

			DataInputStream dis = new DataInputStream(mySocket.getInputStream());
			DataOutputStream dos = new DataOutputStream(mySocket.getOutputStream());
			System.out.println("Server is hearing on port " + portNumber);

			// This is a demo data
			// 1. Clean your data
			// 2. Pre-process your data, map it for example to other forms
			// 3. Send it to the server like the following.

			List<DataItem> dataItems = Utils.generateExampleData(batchSize);

			List<byte[]> pages = Utils.packageToPages(dataItems);

			// Then we send the pages over to the server.
			for (byte[] bs : pages) {

				// tell the server that we have data to send
				dos.writeInt(1);
				dos.flush();

				System.out.println("Sending a page of data to server");
				// then write the entire page and flush it
				dos.write(bs);
				dos.flush();

				while (dis.readInt() != 1) {
					System.out.println("While true");
					// Here client asks the server if the it can process more data.
					//
					try {
						// !TODO: We sleep here but you can do a lot more thing.s

						Thread.sleep(500);
						System.out.println("Waiting for the server ... ");
					} catch (InterruptedException e) {

						e.printStackTrace();
					}
				}
			}

			// Good bye! We have no more data.
			// Tell the server to terminate.
			dos.writeInt(0);
			dos.close();

		} catch (IOException e) {
			e.printStackTrace();
		}

	}
}
