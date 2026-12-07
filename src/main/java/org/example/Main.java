package org.example;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.storage.StorageLevel;
import scala.Tuple2;

import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * Global climate analysis with NOAA GSOD, RDD API.
 * The steps follow the subject in order: Task 1, Task 2, Task 3.A, 3.B, 3.C, Task 4, validation.
 *
 * <pre>
 * Arguments: &lt;input csv&gt; &lt;country-list.txt&gt; [output dir] [--no-cache] [--wait]
 *   e.g.  "data/2022/*.csv" data/country-list.txt output-2022
 *   --no-cache  do not persist the enriched RDD (cache comparison of the distributed study)
 *   --wait      keep the application (and the Spark UI on http://localhost:4040) open at the end
 * The master is given by spark-submit --master local[*] (or -Dspark.master=local[*] in the IDE).
 * </pre>
 */
public final class Main {

    public static void main(String[] args) throws IOException {
        List<String> flags = new ArrayList<>(Arrays.asList(args));
        boolean cache = !flags.remove("--no-cache");
        boolean waitAtEnd = flags.remove("--wait");
        if (flags.size() < 2) {
            System.err.println("Usage: Main <input csv> <country-list.txt> [output dir] [--no-cache] [--wait]");
            System.exit(1);
        }
        String inputPath = flags.get(0);
        Path countryFile = Paths.get(flags.get(1));
        Path outputDir = Paths.get(flags.size() > 2 ? flags.get(2) : "output");

        SparkConf conf = new SparkConf().setAppName("GSOD climate analysis");
        try (JavaSparkContext sc = new JavaSparkContext(conf)) {
            sc.setLogLevel("WARN");
            long start = System.nanoTime();
            Task4SaveResults out = new Task4SaveResults(outputDir);

            // ============================ Task 1: load and clean ============================
            Task1LoadAndClean.Counters counters = new Task1LoadAndClean.Counters(sc);
            JavaRDD<Observation> observations = Task1LoadAndClean.loadAndClean(sc, inputPath, counters);

            // ============================ Task 2: enrich ============================
            Broadcast<Map<String, String>> countries = sc.broadcast(Task2Enrich.loadCountryList(countryFile));
            JavaRDD<WeatherDay> allDays = Task2Enrich.enrich(observations, countries);

            // The enriched RDD is reused by every analysis: persist it once (memory, spill to disk).
            if (cache) {
                allDays.persist(StorageLevel.MEMORY_AND_DISK());
            }

            // First action: runs Task 1 + Task 2 once, fills the cache and the accumulators.
            sc.setJobDescription("Task 1+2 load, clean, enrich (fills the cache)");
            long keptRecords = allDays.count();
            out.writeCsv("cleaning_report", "reason,count", counters.report(keptRecords));

            sc.setJobDescription("Task 2 unmapped country codes");
            List<String> unmappedRows = new ArrayList<>();
            for (Tuple2<String, Long> code : Task2Enrich.unmappedCodes(allDays)) {
                unmappedRows.add(Task4SaveResults.csv(code._1(), code._2()));
            }
            out.writeCsv("unmapped_codes", "fips_code,n_records", unmappedRows);

            // Every result shows a country name: the analyses use the mapped records only.
            JavaRDD<WeatherDay> days = allDays.filter(d -> d.countryName() != null);

            // ============================ Task 3.A: temperature ============================
            String warmestYear = Task3ATemperature.run(sc, days, out);

            // ============================ Task 3.B: precipitation ============================
            String wettestCountry = Task3BPrecipitation.run(sc, days, out);

            // ============================ Task 3.C: extreme events ============================
            String highestGust = Task3CExtremes.run(sc, days, out);

            // ============================ Task 4: summary ============================
            // (the csv files of Task 3 are already written by Task4SaveResults inside each analysis)
            out.writeText("summary.txt", List.of(warmestYear, wettestCountry, highestGust));

            // ============================ Validation ============================
            Validation.run(sc, allDays, days, out);

            System.out.printf("%nDone in %.1f s, results in %s%n",
                    (System.nanoTime() - start) / 1e9, out.directory().toAbsolutePath().normalize());

            if (waitAtEnd) {
                System.out.println("Spark UI: http://localhost:4040 - press Enter to stop.");
                System.in.read();
            }
        }
    }
}
