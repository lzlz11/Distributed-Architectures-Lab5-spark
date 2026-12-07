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
 * Arguments: &lt;input csv&gt; &lt;country-list.txt&gt; [output dir] [options]
 *   e.g.  "data/2022/*.csv" data/country-list.txt output-2022
 *   --partitions=N  partitions after loading (default 48); 0 = one partition per file (small files)
 *   --no-cache      do not persist the cleaned RDD (cache comparison of the distributed study)
 *   --raw-codes     use the country code written in each record, without the station reference
 *   --wait          keep the application (and the Spark UI on http://localhost:4040) open at the end
 * The master is given by spark-submit --master local[*] (or -Dspark.master=local[*] in the IDE).
 * </pre>
 */
public final class Main {

    public static void main(String[] args) throws IOException {
        List<String> flags = new ArrayList<>(Arrays.asList(args));
        boolean cache = !flags.remove("--no-cache");
        boolean stationCodes = !flags.remove("--raw-codes");
        boolean waitAtEnd = flags.remove("--wait");
        int partitions = partitionsOption(flags);
        if (flags.size() < 2) {
            System.err.println("Usage: Main <input csv> <country-list.txt> [output dir] "
                    + "[--partitions=N] [--no-cache] [--raw-codes] [--wait]");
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
            JavaRDD<Observation> observations =
                    Task1LoadAndClean.loadAndClean(sc, inputPath, counters, partitions);

            // The cleaned RDD is the expensive part (reading thousands of files, parsing the CSV) and
            // every analysis starts from it: persist it once (memory first, spill to disk if needed).
            if (cache) {
                observations.persist(StorageLevel.MEMORY_AND_DISK());
            }

            // First action: runs Task 1 once, fills the cache and the accumulators.
            sc.setJobDescription("Task 1 load and clean (fills the cache)");
            long keptRecords = observations.count();
            System.out.printf("%nTask 1: %d records kept, %d partitions%n",
                    keptRecords, observations.getNumPartitions());
            out.writeCsv("cleaning_report", "reason,count", counters.report(keptRecords));

            // ============================ Task 2: enrich ============================
            Map<String, String> countryList = Task2Enrich.loadCountryList(countryFile);
            Broadcast<Map<String, String>> countries = sc.broadcast(countryList);

            // Task 2 is a cheap narrow map on top of the cached observations: it is not cached again
            // (that would double the memory), it simply runs in the first stage of each job.
            JavaRDD<WeatherDay> allDays;
            Map<String, Task2Enrich.StationReference> references = null;
            List<String> codeChanges = List.of();
            if (stationCodes) {
                sc.setJobDescription("Task 2 reference country code of each station");
                references = Task2Enrich.stationReferences(observations);
                allDays = Task2Enrich.enrich(observations, countries, sc.broadcast(references));

                sc.setJobDescription("Task 2 stations whose country code changes");
                codeChanges = Task2Enrich.codeChanges(allDays, countryList);
                out.writeCsv("country_code_changes",
                        "station_id,station_name,reference_code,reference_country,"
                                + "other_code,other_code_in_country_list,first_date,n_records", codeChanges);
            } else {
                allDays = Task2Enrich.enrichWithRecordCodes(observations, countries);
            }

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
            Validation.run(sc, allDays, days, out, references, codeChanges.size());

            System.out.printf("%nDone in %.1f s, results in %s%n",
                    (System.nanoTime() - start) / 1e9, out.directory().toAbsolutePath().normalize());

            if (waitAtEnd) {
                System.out.println("Spark UI: http://localhost:4040 - press Enter to stop.");
                System.in.read();
            }
        }
    }

    /** Reads and removes "--partitions=N" from the arguments; default when absent. */
    static int partitionsOption(List<String> flags) {
        int partitions = Task1LoadAndClean.DEFAULT_PARTITIONS;
        for (String flag : new ArrayList<>(flags)) {
            if (flag.startsWith("--partitions=")) {
                partitions = Integer.parseInt(flag.substring("--partitions=".length()));
                flags.remove(flag);
            }
        }
        return partitions;
    }
}
