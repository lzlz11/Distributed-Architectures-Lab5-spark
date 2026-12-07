package org.example;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;

import java.io.IOException;
import java.nio.file.Paths;
import java.util.Locale;

/**
 * E1 - Scalability. Runs ONE analysis (3B.1 seasonal precipitation per country) from the raw CSV,
 * without cache, and prints the time. The master (local[1], local[2], local[4], local[*]) and the
 * input (1, 2 or 3 years) are given on the command line: see scripts/run_e1.sh.
 * Number of tasks and shuffle size are read in the Spark UI (Stages tab) or the event log.
 *
 * Arguments: &lt;input csv&gt; &lt;country-list.txt&gt; [--wait]
 */
public final class ExperimentE1 {

    public static void main(String[] args) throws IOException {
        SparkConf conf = new SparkConf().setAppName("E1 scalability " + args[0]);
        try (JavaSparkContext sc = new JavaSparkContext(conf)) {
            sc.setLogLevel("WARN");
            long start = System.nanoTime();

            Task1LoadAndClean.Counters counters = new Task1LoadAndClean.Counters(sc);
            JavaRDD<Observation> observations = Task1LoadAndClean.loadAndClean(sc, args[0], counters);
            JavaRDD<WeatherDay> days = Task2Enrich
                    .enrich(observations, sc.broadcast(Task2Enrich.loadCountryList(Paths.get(args[1]))))
                    .filter(d -> d.countryName() != null && d.precipMm() != null);

            sc.setJobDescription("E1 seasonal precipitation per country");
            long groups = Task3BPrecipitation.seasonalTotals(days).count();

            double seconds = (System.nanoTime() - start) / 1e9;
            System.out.printf(Locale.ROOT, "E1 master=%s input=%s input_partitions=%d groups=%d time_s=%.1f%n",
                    sc.master(), args[0], observations.getNumPartitions(), groups, seconds);

            if (args.length > 2 && args[2].equals("--wait")) {
                System.out.println("Spark UI: http://localhost:4040 - press Enter to stop.");
                System.in.read();
            }
        }
    }
}
