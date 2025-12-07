package edu.utexas.cs.cs378;

//imports
import java.io.Serializable;

//class for universal constants and classes
public class Classes {

    /*
        * TaxiRecord class to hold taxi data
        0 medallion an md5sum of the identifier of the taxi - vehicle bound (Taxi ID) ~String
        1 hack license an md5sum of the identifier for the taxi license (Driver ID) ~String
        2 pickup datetime time when the passenger(s) were picked up ~String (has a comma)
        3 dropoff datetime time when the passenger(s) were dropped off ~String (has a comma)
        4 trip time in secs duration of the trip ~Integer
        5 trip distance trip distance in miles ~Double
        6 pickup longitude longitude coordinate of the pickup location ~Double
        7 pickup latitude latitude coordinate of the pickup location ~Double
        8 dropoff longitude longitude coordinate of the drop-off location ~Double
        9 dropoff latitude latitude coordinate of the drop-off location ~Double
        10 payment type the payment method -credit card or cash ~String
        11 fare amount fare amount in dollars ~Double
        12 surcharge surcharge in dollars ~Double
        13 mta tax tax in dollars ~Double
        14 tip amount tip in dollars ~Double
        15 tolls amount bridge and tunnel tolls in dollars ~Double
        16 total amount total paid amount in dollars ~Double
    */

   /* Example CSV line:
   0EC22AAF491A8BD91F279350C2B010FD , 7 7 8 C92B26AE78A9EBDF96B49C67E4007
    , 2 0 1 3 − 0 1 − 0 1 , 0 0 : 0 1 : 0 0 , 2 0 1 3 − 0 1 − 0 1
    0 0 : 0 3 : 0 0 , 1 2 0 , 0 . 7 1 , − 7 3 . 9 7 3 1 4 5 , 4 0 . 7 5 2 8 2 7 , − 7 3 . 9 6 5 8 9 7 7 3 . 9 6 5 8 9 7 , 4 0 . 7 6 0 4 4 5 , CSH
    , 4 . 0 0 , 0 . 5 0 , 0 . 5 0 , 0 . 0 0 , 0 . 0 0 , 5 . 0 0
    */
    public static class TaxiRecord implements Serializable {
        public String medallion;
        public String hack_license;
        public String pickup_datetime;
        public String dropoff_datetime;
        public Integer trip_time;
        public Double trip_distance;
        public Double pickup_longitude;
        public Double pickup_latitude;
        public Double dropoff_longitude;
        public Double dropoff_latitude;
        public String payment_type;
        public Double fare_amount;
        public Double surcharge;
        public Double mta_tax;
        public Double tip_amount;
        public Double tolls_amount;
        public Double total_amount;

        public TaxiRecord() {
            // Default constructor for Kryo
        }

        public TaxiRecord(String medallion, String hack_license, String pickup_datetime, String dropoff_datetime,
                          Integer trip_time, Double trip_distance, Double pickup_longitude, Double pickup_latitude,
                          Double dropoff_longitude, Double dropoff_latitude, String payment_type, Double fare_amount,
                          Double surcharge, Double mta_tax, Double tip_amount, Double tolls_amount, Double total_amount) {
            this.medallion = medallion;
            this.hack_license = hack_license;
            this.pickup_datetime = pickup_datetime;
            this.dropoff_datetime = dropoff_datetime;
            this.trip_time = trip_time;
            this.trip_distance = trip_distance;
            this.pickup_longitude = pickup_longitude;
            this.pickup_latitude = pickup_latitude;
            this.dropoff_longitude = dropoff_longitude;
            this.dropoff_latitude = dropoff_latitude;
            this.payment_type = payment_type;
            this.fare_amount = fare_amount;
            this.surcharge = surcharge;
            this.mta_tax = mta_tax;
            this.tip_amount = tip_amount;
            this.tolls_amount = tolls_amount;
            this.total_amount = total_amount;
        }
            

        //Parses the csv line for this object
        public boolean parse(String line) {
            String[] parts = line.split(",");
            if (parts.length != 17) {
                return false; // Invalid line
            }
            try {
                this.medallion = parts[0];
                this.hack_license = parts[1];
                this.pickup_datetime = parts[2];
                this.dropoff_datetime = parts[3];
                this.trip_time = Integer.parseInt(parts[4]);
                this.trip_distance = Double.parseDouble(parts[5]);
                this.pickup_longitude = Double.parseDouble(parts[6]);
                this.pickup_latitude = Double.parseDouble(parts[7]);
                this.dropoff_longitude = Double.parseDouble(parts[8]);
                this.dropoff_latitude = Double.parseDouble(parts[9]);
                this.payment_type = parts[10];
                this.fare_amount = Double.parseDouble(parts[11]);
                this.surcharge = Double.parseDouble(parts[12]);
                this.mta_tax = Double.parseDouble(parts[13]);
                this.tip_amount = Double.parseDouble(parts[14]);
                this.tolls_amount = Double.parseDouble(parts[15]);
                this.total_amount = Double.parseDouble(parts[16]);
            } catch (NumberFormatException e) {
                return false; // Invalid number format
            }
            return true; // Successfully parsed
        }


        //Convert me back to a CSV line
        @Override
        public String toString() {
            //return fare_amount.toString();
            return medallion + "," + hack_license + "," + pickup_datetime + "," + dropoff_datetime + "," +
                    trip_time + "," + trip_distance + "," + pickup_longitude + "," + pickup_latitude + "," +
                    dropoff_longitude + "," + dropoff_latitude + "," + payment_type + "," + fare_amount + "," +
                    surcharge + "," + mta_tax + "," + tip_amount + "," + tolls_amount + "," + total_amount;
        }
    }
}