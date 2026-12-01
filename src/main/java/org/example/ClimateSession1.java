package org.example;

import au.com.bytecode.opencsv.CSVParser;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.broadcast.Broadcast;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

public class ClimateSession1 {
    public static void main(String[] args) throws IOException {
        Map<String, String> countries = new HashMap<>();
        for (String line : Files.readAllLines(Paths.get(args[1]))) {
            String[] parts = line.trim().split("\\s+", 2);
            if (parts.length == 2 && parts[0].matches("[A-Z]{2}")) {
                countries.put(parts[0], parts[1]);
            }
        }

        SparkConf conf = new SparkConf().setAppName("ClimateSession1");
        try (JavaSparkContext sc = new JavaSparkContext(conf)) {
            sc.setLogLevel("WARN");
            Broadcast<Map<String, String>> lookup = sc.broadcast(countries);

            JavaRDD<String> cleaned = sc.textFile(args[0])
                    .map(line -> clean(line, lookup.value()))
                    .filter(row -> row != null);

            System.out.println("station_id | date | station_name | country_name | avg_temp_c");
            cleaned.take(5).forEach(System.out::println);

            System.out.println("Open the Spark UI, then press Enter.");
            System.in.read();
        }
    }

    private static String clean(String line, Map<String, String> countries) {
        try {
            String[] fields = new CSVParser().parseLine(line);
            if (fields.length != 28 || fields[0].equals("STATION")) {
                return null;
            }

            LocalDate date = LocalDate.parse(fields[1]);
            double tempF = Double.parseDouble(fields[6]);
            if (tempF == 9999.9 || !Double.isFinite(tempF)) {
                return null;
            }

            String name = fields[5];
            int comma = name.lastIndexOf(',');
            if (comma < 0) {
                return null;
            }

            String code = name.substring(comma + 1).trim();
            String country = countries.get(code);
            if (country == null) {
                return null;
            }

            double tempC = (tempF - 32) * 5.0 / 9.0;
            return String.format(Locale.ROOT, "%s | %s | %s | %s | %.2f",
                    fields[0], date, name.substring(0, comma).trim(), country, tempC);
        } catch (IOException | NumberFormatException | DateTimeParseException e) {
            return null;
        }
    }
}