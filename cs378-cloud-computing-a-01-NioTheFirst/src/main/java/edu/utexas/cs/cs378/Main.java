package edu.utexas.cs.cs378;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.io.IOException;
import java.nio.file.Files;

public class Main {

	/**
	 * A main method to run examples.
	 *
	 * @param args not used
	 */
	public static void main(String[] args) {

		String inputFile = "taxi-data-sorted-small.csv.bz2";
		String outputFile = "../taxi-data-sorted-small.csv";
		// If a different input file is provided as a command-line argument
		if(args.length > 0) {
			inputFile = args[0];
		}

		Path inputPath = Paths.get(inputFile);
		Path outputDirPath = Paths.get("../temp_output"); // Directory for temporary files created by Reader
		Path finalSortedFilePath = Paths.get("../final_sorted_taxi_records.txt"); // Final sorted output file

		try {
			// Create the output directory if it doesn't exist
			Files.createDirectories(outputDirPath);

			System.out.println("Starting decompression of " + inputFile + "...");
			Decompress.decompressBz2(inputFile, outputFile);
			System.out.println("Decompression complete. Decompressed file: " + outputFile);

			System.out.println("Starting to generate temporary sorted files...");
			List<Path> tempFiles = TwoCoreReader.generateSortedTempFromCSV(Paths.get(outputFile), outputDirPath);
			System.out.println("Generated " + tempFiles.size() + " temporary files.");

			System.out.println("Starting to merge and externally sort temporary files...");
			ExternalSorter.mergeSortedFiles(tempFiles, finalSortedFilePath);
			System.out.println("External sorting complete. Final sorted data written to: " + finalSortedFilePath);

		} catch (Exception e) {
			System.err.println("An error occurred during the sorting process: " + e.getMessage());
			e.printStackTrace();
		}
	}
}