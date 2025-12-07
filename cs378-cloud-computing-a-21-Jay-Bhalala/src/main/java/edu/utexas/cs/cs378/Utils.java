package edu.utexas.cs.cs378;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

public class Utils {

	//Networking constants
	static final int clientAck = 0xAC;  // client to server
	static final int serverAck = 0xCA; // server to client

	static final int clientDone = 0xAD; // client to server
	static final int clientDoneAck = 0xDA; // server to client



	/** DTO for hourlyData. Kryo-friendly */
	public static class HourlyData implements java.io.Serializable {
		private static final long serialVersionUID = 1L;
		private int hour;
		private double totalEarnings;
		private double rideCount;

		public HourlyData() {}

		public HourlyData(int hour, double totalEarnings, double rideCount) {
			this.hour = hour;
			this.totalEarnings = totalEarnings;
			this.rideCount = rideCount;
		}

		public int getHour() { return hour; }
		public double getTotalEarnings() { return totalEarnings; }
		public double getRideCount() { return rideCount; }

		public void setHour(int hour) { this.hour = hour; }
		public void setTotalEarnings(double totalEarnings) { this.totalEarnings = totalEarnings; }
		public void setRideCount(double rideCount) { this.rideCount = rideCount; }
	}

	/** DTO for driverData in Reducer (Driver, Total Earnings, Total triptime seconds). Kryo-friendly */
	public static class DriverTotal implements java.io.Serializable {
		private static final long serialVersionUID = 1L;
		private String hack;   // driver id (hack license)
		private double total;  // total paid amount for this trip
		//private int secs;      // total trip time in seconds
		private double secs;      // total trip time in hours (for avg speed calculation)

		public DriverTotal() {}
		public DriverTotal(String hack, double total, double secs) {
			this.hack = hack;
			this.total = total;
			this.secs = secs;
		}

		public String getHack()  { return hack; }
		public double getTotal() { return total; }
		public double getSecs()     { return secs; }

		public void setHack(String hack)   { this.hack = hack; }
		public void setTotal(double total) { this.total = total; }
		public void setSecs(double secs)      { this.secs = secs; }
	}
	


	/** DTO for per-trip driver data. Kryo-friendly (no-arg ctor, non-final fields). */
    public static class Driverdata implements java.io.Serializable {
        private static final long serialVersionUID = 1L;

        private String hack;   // driver id (hack license)
        private String med;    // medallion / vehicle id
        private double total;  // total paid amount for this trip
		private int secs;      // trip time in secs
		private int hour;

        /** No-arg constructor required by many serializers (incl. Kryo). */
        public Driverdata() {}

        public Driverdata(String hack, String med, double total) {
            this.hack = hack;
            this.med = med;
            this.total = total;
        }

		public Driverdata(String hack, String med, double total, int secs, int hour) {
            this.hack = hack;
            this.med = med;
            this.total = total;
            this.secs = secs;
			this.hour = hour;
        }

        public String getHack()  { return hack; }
        public String getMed()   { return med; }
        public double getTotal() { return total; }
        public int getSecs()     { return secs; }
		public int getHour()     { return hour; }

        public void setHack(String hack)   { this.hack = hack; }
        public void setMed(String med)     { this.med = med; }
        public void setTotal(double total) { this.total = total; }
        public void setSecs(int secs)      { this.secs = secs; }
		public void setHour(int hour)      { this.hour = hour; }

        @Override public String toString() {
            return "Driverdata{hack='" + hack + "', med='" + med + "', total=" + total + ", secs=" + secs + ", hour=" + hour + "}";
        }

        @Override public boolean equals(Object o) {
            if (this == o) return true;
            if (!(o instanceof Driverdata)) return false;
            Driverdata that = (Driverdata) o;
            return Double.doubleToLongBits(total) == Double.doubleToLongBits(that.total)
                && java.util.Objects.equals(hack, that.hack)
				&& java.util.Objects.equals(med, that.med)
				&& secs == that.secs
				&& hour == that.hour;
        }

        @Override public int hashCode() {
            return java.util.Objects.hash(hack, med, Double.doubleToLongBits(total), secs, hour);
        }
    }

	// AI generated function
	public static void print5Err(Path input) throws IOException {
		int printed = 0;
		try (BufferedReader br = Files.newBufferedReader(input, StandardCharsets.UTF_8)) {
			String line;
			while ((line = br.readLine()) != null) {
				if (!validCheck(line)) {
					if (printed < 5) {
						System.out.println(line);
						printed++;
					}
				}
			}
		}
		if (printed == 0) {
			System.out.println("No erroneous lines found.");
		}
	}


	// AI generated function
	public static boolean validCheck(String line) {
		// count commas
		int commas = 0;
		for (int i = 0; i < line.length(); i++) {
			if (line.charAt(i) == ',') commas++;
		}
		if (commas != 16)
			return false;


		// split fields
		String[] parts = line.split(",", -1);
		if (parts.length != 17)
			return false;
		try {
			int tripTime = Integer.parseInt(parts[4]);
			double fare = Double.parseDouble(parts[11]);
			double surcharge = Double.parseDouble(parts[12]);
			double mta = Double.parseDouble(parts[13]);
			double tip = Double.parseDouble(parts[14]);
			double tolls = Double.parseDouble(parts[15]);
			double total = Double.parseDouble(parts[16]);


			// new thresholds for p3
			if (total < 5.0 || total > 300.0)
				return false;
			if (tip < 5.0 || tip > 300.0)
				return false;

			//NEW: trip time is not 0
			if (tripTime <= 0)
				return false;



			// sum check
			double sum = fare + surcharge + mta + tip + tolls;
			return Math.abs(sum - total) < 0.01;
		} catch (NumberFormatException e) {
			return false;
		}
	}

	/**
	 * Reads back a list of DataItems from a byte array.
	 * 
	 * @param dataRead
	 * @return
	 */
	public static List<DataItem> readFromAPage(byte[] dataRead) {

		ByteBuffer byteBuffer = ByteBuffer.wrap(dataRead);

		// Get the number of objects that we have to read.
		int numberOfObjects = byteBuffer.getInt(); // 4 bytes
		
		System.out.println("number of Objects is: " + numberOfObjects );

		// pre-allocate a list of objects.
		List<DataItem> myDataItems = new ArrayList<DataItem>(numberOfObjects);

		// 1. read first the object size as an integer
		// 2. read back the object bytes
		// 3. de-serialze an object
		// 4. add the object to the list and return. 

		for (int i = 0; i < numberOfObjects; i++) {

			int objectSize = byteBuffer.getInt(); // 4 bytes
			byte[] objectBytes = new byte[objectSize]; // get the object bytes
			// now get the bytes of the object. 
			byteBuffer.get(objectBytes, 0, objectSize);

			// De-serialize an object from the objectButes
			DataItem myDataItem = new DataItem().deserializeFromBytes(objectBytes);
			
			// Add it to the return list.
			myDataItems.add(myDataItem);

		}

		return myDataItems;

	}

	/**
	 * This method packages a list of DataItems into list of pages. It may happen
	 * that some portion of a page at the end will remain empty.
	 * 
	 * @param dataItems
	 * @return
	 */
	public static List<byte[]> packageToPages(List<DataItem> dataItems) {

		int sizeCounter = 4; // we need 4 bytes of an int to write the number of objects at the beginning of
							 // each page.

		// initializations 
		List<byte[]> objectsInBytesTemp = new ArrayList<byte[]>();

		List<byte[]> pageList = new ArrayList<byte[]>();
	
		ByteBuffer byteBuffer = ByteBuffer.allocate(Const.PAGESIZE);

		// counter for objects in each page.
		int objectCounter = 0;
		
		
		for (int i = 0; i < dataItems.size(); i++) {
			
			// get the objects bytes and de-serialize them 
			DataItem myDataItem = dataItems.get(i);

			byte[] bytesOfIt = myDataItem.handSerializationWithByteBuffer();

			objectsInBytesTemp.add(bytesOfIt);

			// increase the size
			sizeCounter = sizeCounter + 4 + bytesOfIt.length;
			
			objectCounter++;

			// if we have enough objects for a page, then dump it to a page and get a new
			// page.
			if (sizeCounter > Const.PAGESIZE) {
                //skip the last object because it cause a page overflow. 
				//1. add the count of objects on this page. 
				byteBuffer.putInt(objectCounter-1);
				
				// We add all object, and skip the last object because it cause a page overflow. 
				for (int j = 0; j < objectsInBytesTemp.size() - 1 ; j++) {
					
					byteBuffer.putInt(objectsInBytesTemp.get(j).length);
					byteBuffer.put(objectsInBytesTemp.get(j));
				}
	
				
				// a page is ready
				pageList.add(byteBuffer.array());
				
				// reset for a new page and adding the last object before full. 
				byteBuffer = ByteBuffer.allocate(Const.PAGESIZE);
				byte[] lastObjectBeforeFull = objectsInBytesTemp.get(objectsInBytesTemp.size() -1 );
				
				// get a fresh list 
				objectsInBytesTemp = new ArrayList<byte[]>();
				// add the last object to the new page. 
				objectsInBytesTemp.add(lastObjectBeforeFull);
				
				sizeCounter = 4; // 4 for the object numbers, and 4 for the length of the last object. 
				sizeCounter = sizeCounter + 4 + lastObjectBeforeFull.length; 
				objectCounter = 1;
				

			}// end of IF statement. 

		}
		
		
		// one page at the end, for the case that we have data less than a page. 
		
		byteBuffer.putInt(objectCounter);
		for (int j = 0; j < objectsInBytesTemp.size(); j++) {
			
			byteBuffer.putInt(objectsInBytesTemp.get(j).length);
			byteBuffer.put(objectsInBytesTemp.get(j));
		}
		pageList.add(byteBuffer.array());
		System.out.println("Page number " + pageList.size() );

		System.out.println("Number of data pages to send to server is: " + pageList.size());

		return pageList;

	}

	
	/*
	 * Generates some example Data.
	 */
	public static List<DataItem> generateExampleData(int number) {
		List<DataItem> items = new ArrayList<DataItem>(number);

		for (int i = 0; i < number; i++) {
			DataItem myObject = new DataItem("ID-NUMBER-" + i, i + 1, i + 2);
			items.add(myObject);
		}
		return items;

	}

}
