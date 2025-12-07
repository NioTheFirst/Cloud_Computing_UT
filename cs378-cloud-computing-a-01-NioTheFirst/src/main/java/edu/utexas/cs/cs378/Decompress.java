package edu.utexas.cs.cs378;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.commons.compress.compressors.bzip2.BZip2CompressorInputStream;

//bz5346 notes: This is one core, but doesn't stress ram. One time cost. 

public class Decompress {

    public static void decompressBz2(String inputFilePath, String outputFilePath) throws IOException {
        //Check if the output file name exists. If it does, we do not want to waste time decompressing it again.
        File outputFile = new File(outputFilePath);
        if (outputFile.exists()) {
            System.out.println("Output file already exists. Skipping decompression.");
            return;
        }
        
        try (InputStream fileInputStream = Files.newInputStream(Paths.get(inputFilePath));
             BufferedInputStream bufferedInputStream = new BufferedInputStream(fileInputStream);
             BZip2CompressorInputStream bzIn = new BZip2CompressorInputStream(bufferedInputStream);
             OutputStream fout = Files.newOutputStream(Paths.get(outputFilePath), StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
             BufferedOutputStream bufferedOut = new BufferedOutputStream(fout)) {

            byte[] buffer = new byte[1 << 23]; // 8MB buffer
            int n;
            while ((n = bzIn.read(buffer)) != -1) {
                bufferedOut.write(buffer, 0, n);
            }
        }
    }

    public static void main(String[] args) {
        //testing purposes
        String inputFilePath = "/u/bz5346/cs378-cloud-computing-a-01-NioTheFirst/taxi-data-sorted-small.csv.bz2";
        String outputFilePath = "/u/bz5346/cs378-cloud-computing-a-01-NioTheFirst/taxi-data-sorted-small.csv";

        try {
            decompressBz2(inputFilePath, outputFilePath);
            System.out.println("Decompression completed successfully.");
        } catch (IOException e) {
            System.err.println("An error occurred during decompression: " + e.getMessage());
        }
    }
}