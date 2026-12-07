package org.example;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.storage.StorageLevel;
import scala.Tuple2;

import java.io.IOException;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * E2 - Shuffle cost. Not part of the main flow; compare the jobs in the Spark UI (Stages tab:
 * shuffle read / shuffle write).
 * <ol>
 *   <li>E2.1 the same aggregation (yearly average temperature per country) with groupByKey and with reduceByKey</li>
 *   <li>E2.2 the country lookup as a broadcast variable and as an RDD join</li>
 * </ol>
 * Arguments: &lt;input csv&gt; &lt;country-list.txt&gt; [--wait]
 */
public final class ExperimentE2 {

    public static void main(String[] args) throws IOException {
        SparkConf conf = new SparkConf().setAppName("E2 shuffle cost");
        try (JavaSparkContext sc = new JavaSparkContext(conf)) {
            sc.setLogLevel("WARN");
            Map<String, String> countryMap = Task2Enrich.loadCountryList(Paths.get(args[1]));

            // Same input for every variant: the cleaned observations, cached once.
            Task1LoadAndClean.Counters counters = new Task1LoadAndClean.Counters(sc);
            JavaRDD<Observation> observations = Task1LoadAndClean
                    .loadAndClean(sc, args[0], counters, Task1LoadAndClean.DEFAULT_PARTITIONS)
                    .persist(StorageLevel.MEMORY_AND_DISK());
            sc.setJobDescription("E2.0 load and cache the observations");
            System.out.println("observations: " + observations.count());

            // ===================== E2.1 groupByKey vs reduceByKey =====================
            Broadcast<Map<String, String>> countries = sc.broadcast(countryMap);
            JavaPairRDD<CountryYear, Double> temperatures = Task2Enrich.enrichWithRecordCodes(observations, countries)
                    .filter(d -> d.countryName() != null && d.tempC() != null)
                    .mapToPair(d -> new Tuple2<>(new CountryYear(d.countryName(), d.year()), d.tempC()));

            sc.setJobDescription("E2.1a groupByKey: every temperature is shuffled");
            long t = System.nanoTime();
            Map<CountryYear, Double> withGroup = temperatures
                    .groupByKey()   // SHUFFLE: ALL values cross the network, combined only after the shuffle
                    .mapValues(values -> {
                        double sum = 0;
                        long n = 0;
                        for (double v : values) {
                            sum += v;
                            n++;
                        }
                        return sum / n;
                    })
                    .collectAsMap();
            double groupSeconds = seconds(t);

            sc.setJobDescription("E2.1b reduceByKey: (sum, count) combined before the shuffle");
            t = System.nanoTime();
            Map<CountryYear, Double> withReduce = temperatures
                    .mapValues(SumCount::of)
                    .reduceByKey(SumCount::plus)   // SHUFFLE: map-side combine, one (sum, count) per key and partition
                    .mapValues(SumCount::mean)
                    .collectAsMap();
            double reduceSeconds = seconds(t);

            // ===================== E2.2 broadcast vs RDD join =====================
            sc.setJobDescription("E2.2a lookup with a broadcast map (no shuffle)");
            t = System.nanoTime();
            long withBroadcast = Task2Enrich.enrichWithRecordCodes(observations, countries)
                    .filter(d -> d.countryName() != null)
                    .count();
            double broadcastSeconds = seconds(t);

            sc.setJobDescription("E2.2b lookup with an RDD join (both sides shuffled)");
            t = System.nanoTime();
            List<Tuple2<String, String>> countryPairs = new ArrayList<>();
            countryMap.forEach((code, name) -> countryPairs.add(new Tuple2<>(code, name)));
            JavaPairRDD<String, String> countryRdd = sc.parallelizePairs(countryPairs);
            long withJoin = observations
                    .filter(o -> o.fipsCode() != null)
                    .mapToPair(o -> new Tuple2<>(o.fipsCode(), o))
                    .join(countryRdd)   // SHUFFLE: every observation is moved to the partition of its code
                    .map(e -> Task2Enrich.toWeatherDay(e._2()._1(), e._2()._1().stationName(),
                            e._2()._1().fipsCode(), e._2()._2()))
                    .count();
            double joinSeconds = seconds(t);

            // ===================== results =====================
            boolean sameAverages = withGroup.size() == withReduce.size() && withGroup.entrySet().stream()
                    .allMatch(e -> Math.abs(e.getValue() - withReduce.get(e.getKey())) < 1e-9);
            System.out.printf(Locale.ROOT, "%nE2.1 groupByKey  %.1f s | reduceByKey %.1f s | %d keys | identical: %s%n",
                    groupSeconds, reduceSeconds, withReduce.size(), sameAverages);
            System.out.printf(Locale.ROOT, "E2.2 broadcast   %.1f s | join        %.1f s | records %d vs %d | identical: %s%n",
                    broadcastSeconds, joinSeconds, withBroadcast, withJoin, withBroadcast == withJoin);
            System.out.println("Compare 'Shuffle Read' / 'Shuffle Write' of the E2.x jobs in the Stages tab.");

            if (args.length > 2 && args[2].equals("--wait")) {
                System.out.println("Spark UI: http://localhost:4040 - press Enter to stop.");
                System.in.read();
            }
        }
    }

    private static double seconds(long startNanos) {
        return (System.nanoTime() - startNanos) / 1e9;
    }
}
