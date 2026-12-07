package org.example;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;

import java.io.IOException;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/**
 * E1 - Scalability. Runs ONE analysis (3B.1 seasonal precipitation per country) from the raw CSV,
 * without cache, and prints the time. The master (local[1], local[2], local[4], local[*]) and the
 * input (1, 2 or 3 years) are given on the command line: see scripts/run_e1.sh.
 * Number of tasks and shuffle size are read in the Spark UI (Stages tab) or the event log.
 *
 * Arguments: &lt;input csv&gt; &lt;country-list.txt&gt; [--partitions=N] [--wait]
 *   --partitions=0 keeps one partition per file: the "small files" case, to compare with the default 48.
 */
public final class ExperimentE1 {

    public static void main(String[] args) throws IOException {
        List<String> flags = new ArrayList<>(Arrays.asList(args));
        boolean waitAtEnd = flags.remove("--wait");
        int partitions = Main.partitionsOption(flags);
        String inputPath = flags.get(0);

        SparkConf conf = new SparkConf().setAppName("E1 scalability " + inputPath + " partitions=" + partitions);
        try (JavaSparkContext sc = new JavaSparkContext(conf)) {
            sc.setLogLevel("WARN");
            long start = System.nanoTime();

            Task1LoadAndClean.Counters counters = new Task1LoadAndClean.Counters(sc);
            JavaRDD<Observation> observations = Task1LoadAndClean.loadAndClean(sc, inputPath, counters, partitions);
            JavaRDD<WeatherDay> days = Task2Enrich
                    .enrichWithRecordCodes(observations, sc.broadcast(Task2Enrich.loadCountryList(Paths.get(flags.get(1)))))
                    .filter(d -> d.countryName() != null && d.precipMm() != null);

            // One job, two stages: [textFile, coalesce, parse, enrich, map-side combine] -> SHUFFLE -> [reduce, count]
            sc.setJobDescription("E1 seasonal precipitation per country");
            long groups = Task3BPrecipitation.seasonalTotals(days).count();

            double seconds = (System.nanoTime() - start) / 1e9;
            System.out.printf(Locale.ROOT, "E1 master=%s input=%s partitions=%d groups=%d time_s=%.1f%n",
                    sc.master(), inputPath, observations.getNumPartitions(), groups, seconds);

            if (waitAtEnd) {
                System.out.println("Spark UI: http://localhost:4040 - press Enter to stop.");
                System.in.read();
            }
        }
    }
}
