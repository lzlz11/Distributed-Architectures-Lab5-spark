package org.example;

import au.com.bytecode.opencsv.CSVParser;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.HashMap;
import java.util.Map;

final class WeatherCsvParser {

    static Map<String, String> loadCountries(Path path) throws IOException {
        Map<String, String> countries = new HashMap<>();
        for (String line : Files.readAllLines(path)) {
            String[] parts = line.trim().split("\\s+", 2);
            if (parts.length == 2 && parts[0].matches("[A-Z]{2}")) {
                countries.put(parts[0], parts[1]);
            }
        }
        return countries;
    }

    static WeatherRecord parse(String line, Map<String, String> countries) {
        try {
            String[] fields = new CSVParser().parseLine(line);
            if (fields.length != 28 || fields[0].equals("STATION")) {
                return null;
            }

            LocalDate date = LocalDate.parse(fields[1]);
            String name = fields[5];
            int comma = name.lastIndexOf(',');
            if (comma < 0) {
                return null;
            }
            String country = countries.get(name.substring(comma + 1).trim());
            if (country == null) {
                return null;
            }

            return new WeatherRecord(fields[0], name.substring(0, comma).trim(),
                    country, date, parseTemperatureC(fields[6]), parseTemperatureC(fields[20]),
                    parseLatitude(fields[2]), parsePrecipitationMm(fields[24], fields[25]));
        } catch (IOException | DateTimeParseException e) {
            return null;
        }
    }

    private static Double parseTemperatureC(String value) {
        Double fahrenheit = parseNumber(value);
        return fahrenheit == null || fahrenheit == 9999.9
                ? null : (fahrenheit - 32) * 5.0 / 9.0;
    }

    private static Double parseLatitude(String value) {
        Double latitude = parseNumber(value);
        return latitude != null && latitude >= -90 && latitude <= 90 ? latitude : null;
    }

    private static Double parsePrecipitationMm(String value, String attribute) {
        Double inches = parseNumber(value);
        if (inches == null || inches < 0 || inches == 99.99 || attribute.trim().equals("I")) {
            return null;
        }
        return inches * 25.4;
    }

    private static Double parseNumber(String value) {
        try {
            double number = Double.parseDouble(value);
            return Double.isFinite(number) ? number : null;
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
