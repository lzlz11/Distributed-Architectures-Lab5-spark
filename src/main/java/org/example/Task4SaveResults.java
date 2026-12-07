package org.example;

import org.apache.spark.api.java.JavaRDD;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;

/**
 * Task 4 - Save results.
 * Every result is a small aggregate (at most a few hundred thousand lines), so the rows are formatted
 * on the executors, gathered into one partition with coalesce(1), collected to the driver and written
 * as ONE csv file with a header (units in the column names). The driver writes to its local disk.
 */
final class Task4SaveResults {

    private final Path directory;

    Task4SaveResults(Path directory) throws IOException {
        this.directory = directory;
        Files.createDirectories(directory);
    }

    /** Distributed rows: one file, rows sorted (they all start with the country name). */
    void writeCsv(String fileName, String header, JavaRDD<String> rows) throws IOException {
        List<String> lines = new ArrayList<>(rows.coalesce(1).collect());   // coalesce(1): no shuffle, one task
        lines.sort(String::compareTo);
        writeCsv(fileName, header, lines);
    }

    /** Rows already in their final order (rankings, small tables). */
    void writeCsv(String fileName, String header, List<String> rows) throws IOException {
        List<String> lines = new ArrayList<>();
        lines.add(header);
        lines.addAll(rows);
        write(fileName + ".csv", lines);
        System.out.printf("%n[%s.csv] %d rows%n", fileName, rows.size());
        lines.stream().limit(6).forEach(System.out::println);
    }

    void writeText(String fileName, List<String> lines) throws IOException {
        write(fileName, lines);
        System.out.printf("%n[%s]%n", fileName);
        lines.forEach(System.out::println);
    }

    Path directory() {
        return directory;
    }

    private void write(String fileName, List<String> lines) throws IOException {
        Files.write(directory.resolve(fileName), lines, StandardCharsets.UTF_8);
    }

    // ---- formatting helpers (used inside lambdas, so static) ----

    /** One CSV row: strings are quoted when they contain a comma or a quote. */
    static String csv(Object... values) {
        return Arrays.stream(values).map(Task4SaveResults::field).collect(Collectors.joining(","));
    }

    static String round(double value, int decimals) {
        return String.format(Locale.ROOT, "%." + decimals + "f", value);
    }

    private static String field(Object value) {
        String s = String.valueOf(value);
        return s.contains(",") || s.contains("\"") ? "\"" + s.replace("\"", "\"\"") + "\"" : s;
    }
}
