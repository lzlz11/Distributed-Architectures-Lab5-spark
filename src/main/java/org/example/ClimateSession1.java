package org.example;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.storage.StorageLevel;
import scala.Tuple2;
import scala.Tuple3;
import scala.Tuple4;

import java.io.IOException;
import java.io.Serializable;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

public class ClimateSession1 {
    public static void main(String[] args) throws IOException {
        Map<String, String> countries = WeatherCsvParser.loadCountries(Paths.get(args[1]));
        Path outputDirectory = Paths.get(args.length > 2 ? args[2] : "output");

        SparkConf conf = new SparkConf().setAppName("ClimateSession1");
        try (JavaSparkContext sc = new JavaSparkContext(conf)) {
            sc.setLogLevel("WARN");
            Broadcast<Map<String, String>> lookup = sc.broadcast(countries);

            JavaRDD<WeatherRecord> cleaned = sc.textFile(args[0])
                    .map(line -> WeatherCsvParser.parse(line, lookup.value()))
                    .filter(row -> row != null)
                    .persist(StorageLevel.MEMORY_AND_DISK());

            System.out.println("station_id | date | station_name | country_name | avg_temp_c");
            cleaned.filter(row -> row.avgTempC != null)
                    .take(5)
                    .forEach(row -> System.out.printf(Locale.ROOT,
                            "%s | %s | %s | %s | %.2f%n",
                            row.stationId, row.date, row.stationName,
                            row.countryName, row.avgTempC));


            //Calculate the monthly avg temperature
            sc.setJobDescription("Monthly average temperature by station");
            JavaPairRDD<Tuple3<String, Integer, Integer>, Tuple4<Double, Long, String, String>>
                    stationMonths = cleaned
                    .filter(row -> row.avgTempC != null)
                    .mapToPair(row -> new Tuple2<>(
                            new Tuple3<>(row.stationId, row.date.getYear(), row.date.getMonthValue()),
                            new Tuple4<>(row.avgTempC, 1L, row.stationName, row.countryName)))
                    .reduceByKey((a, b) -> new Tuple4<>(
                            a._1() + b._1(), a._2() + b._2(), a._3(), a._4()));

            System.out.println("\nMonthly average temperature by station");
            System.out.printf(Locale.ROOT,
                    "%-11s | %-34s | %-32s | %4s | %5s | %18s | %6s%n",
                    "station_id", "station_name", "country_name", "year", "month",
                    "monthly_avg_temp_c", "n_days");
            stationMonths.take(12).forEach(entry -> {
                Tuple3<String, Integer, Integer> key = entry._1();
                Tuple4<Double, Long, String, String> totals = entry._2();
                System.out.printf(Locale.ROOT,
                        "%-11s | %-34s | %-32s | %4d | %5s | %18.2f | %6d%n",
                        key._1(), totals._3(), totals._4(), key._2(),
                        String.format(Locale.ROOT, "%02d", key._3()),
                        totals._1() / totals._2(), totals._2());
            });


            //Calculate the annual avg temperature
            sc.setJobDescription("Yearly average temperature by station");
            JavaPairRDD<Tuple2<String, Integer>, Tuple4<Double, Long, String, String>>
                    stationYears = stationMonths
                    .mapToPair(entry -> {
                        Tuple3<String, Integer, Integer> monthKey = entry._1();
                        return new Tuple2<>(
                                new Tuple2<>(monthKey._1(), monthKey._2()),
                                entry._2()
                        );
                    })
                    .reduceByKey((a, b) -> new Tuple4<>(
                            a._1() + b._1(),
                            a._2() + b._2(),
                            a._3(),
                            a._4()
                    ));

            System.out.println("\nYearly average temperature by station");
            System.out.printf(Locale.ROOT,
                    "%-11s | %-34s | %-32s | %4s | %18s | %6s%n",
                    "station_id", "station_name", "country_name", "year",
                    "yearly_avg_temp_c", "n_days");

            stationYears.take(12).forEach(entry -> {
                Tuple2<String, Integer> key = entry._1();
                Tuple4<Double, Long, String, String> totals = entry._2();

                double yearlyAvgTempC = totals._1() / totals._2();

                System.out.printf(Locale.ROOT,
                        "%-11s | %-34s | %-32s | %4d | %18.2f | %6d%n",
                        key._1(), totals._3(), totals._4(), key._2(),
                        yearlyAvgTempC, totals._2());
            });



            JavaPairRDD<Tuple3<String, Integer, Integer>, Tuple2<Double, Long>> countryMonths =
                    stationMonths.mapToPair(entry -> {
                        Tuple3<String, Integer, Integer> key = entry._1();
                        Tuple4<Double, Long, String, String> totals = entry._2();
                        return new Tuple2<>(
                                new Tuple3<>(totals._4(), key._2(), key._3()),
                                new Tuple2<>(totals._1(), totals._2())
                        );
                    }).reduceByKey((a, b) ->
                            new Tuple2<>(a._1() + b._1(), a._2() + b._2()));

            JavaPairRDD<Tuple2<String, Integer>, Tuple2<Double, Long>> countryYears =
                    countryMonths.mapToPair(entry -> {
                        Tuple3<String, Integer, Integer> key = entry._1();
                        return new Tuple2<>(new Tuple2<>(key._1(), key._2()), entry._2());
                    }).reduceByKey((a, b) ->
                            new Tuple2<>(a._1() + b._1(), a._2() + b._2()));

            JavaPairRDD<Tuple3<String, Integer, Integer>, Double> countryMonthlyMeans =
                    countryMonths.mapValues(t -> t._1() / t._2());
            JavaPairRDD<Tuple2<String, Integer>, Double> countryYearlyMeans =
                    countryYears.mapValues(t -> t._1() / t._2());

            System.out.println("\nCountry monthly averages (°C)");
            countryMonthlyMeans.take(5).forEach(System.out::println);

            System.out.println("\nCountry yearly averages (°C)");
            countryYearlyMeans.take(5).forEach(System.out::println);




            // tempTrents
            JavaPairRDD<Tuple3<String, String, String>, Tuple2<Integer, Double>> stationPoints =
                    stationYears.filter(entry -> entry._2()._2() >= 300)
                            .mapToPair(entry -> {
                                Tuple2<String, Integer> key = entry._1();
                                Tuple4<Double, Long, String, String> totals = entry._2();
                                return new Tuple2<>(
                                        new Tuple3<>(key._1(), totals._3(), totals._4()),
                                        new Tuple2<>(key._2(), totals._1() / totals._2())
                                );
                            });

            JavaPairRDD<String, Tuple2<Integer, Double>> countryPoints =
                    countryYearlyMeans.mapToPair(entry -> {
                        Tuple2<String, Integer> key = entry._1();
                        return new Tuple2<>(key._1(), new Tuple2<>(key._2(), entry._2()));
                    });

            sc.setJobDescription("Yearly temperature trends");

            System.out.println("\nStation temperature trends");
            System.out.println("station_id | station_name | country_name | trend_c_per_year");
            temperatureTrends(stationPoints).take(5).forEach(entry -> {
                Tuple3<String, String, String> station = entry._1();
                System.out.printf(Locale.ROOT, "%s | %s | %s | %+.3f%n",
                        station._1(), station._2(), station._3(), entry._2());
            });


            // Top 10 countries with the largest warming and cooling
            JavaPairRDD<String, Double> countryTrends = temperatureTrends(countryPoints);

            Comparator<Tuple2<String, Double>> warmingFirst =
                    (Comparator<Tuple2<String, Double>> & Serializable) (a, b) ->
                            Double.compare(b._2(), a._2());

            Comparator<Tuple2<String, Double>> coolingFirst =
                    (Comparator<Tuple2<String, Double>> & Serializable) (a, b) ->
                            Double.compare(a._2(), b._2());

            System.out.println("\nTop 10 warming countries");
            System.out.println("country_name | trend_c_per_year");
            countryTrends.filter(entry -> entry._2() > 0.0)
                    .takeOrdered(10, warmingFirst)
                    .forEach(entry -> System.out.printf(Locale.ROOT, "%s | %+.3f%n",
                            entry._1(), entry._2()));

            System.out.println("\nTop 10 cooling countries");
            System.out.println("country_name | trend_c_per_year");
            countryTrends.filter(entry -> entry._2() < 0.0)
                    .takeOrdered(10, coolingFirst)
                    .forEach(entry -> System.out.printf(Locale.ROOT, "%s | %+.3f%n",
                            entry._1(), entry._2()));



            // warmest year
            JavaPairRDD<String, Tuple2<Integer, Double>> eligibleStationYears =
                    stationPoints
                            .filter(entry -> entry._2()._1() >= 2022 && entry._2()._1() <= 2024)
                            .mapToPair(entry -> new Tuple2<>(entry._1()._1(), entry._2()));

            JavaPairRDD<String, Integer> commonStations = eligibleStationYears
                    .mapValues(point -> 1)
                    .reduceByKey(Integer::sum)
                    .filter(entry -> entry._2() == 3);

            JavaPairRDD<Integer, Tuple2<Double, Long>> yearlyStationTotals =
                    eligibleStationYears.join(commonStations)
                            .mapToPair(entry -> {
                                Tuple2<Integer, Double> point = entry._2()._1();
                                return new Tuple2<>(point._1(), new Tuple2<>(point._2(), 1L));
                            })
                            .reduceByKey((a, b) ->
                                    new Tuple2<>(a._1() + b._1(), a._2() + b._2()));

            List<Tuple2<Integer, Tuple2<Double, Long>>> yearlyMeans =
                    yearlyStationTotals.sortByKey().collect();

            System.out.println("\nYearly averages using the same stations");
            System.out.println("year | avg_temp_c | n_stations");

            for (Tuple2<Integer, Tuple2<Double, Long>> entry : yearlyMeans) {
                Tuple2<Double, Long> totals = entry._2();
                System.out.printf(Locale.ROOT, "%d | %.2f | %d%n",
                        entry._1(), totals._1() / totals._2(), totals._2());
            }
            String warmestYear = yearlyMeans.stream()
                    .max(Comparator.comparingDouble(e -> e._2()._1() / e._2()._2()))
                    .map(e -> String.format(Locale.ROOT, "Warmest year: %d (%.2f °C)",
                            e._1(), e._2()._1() / e._2()._2()))
                    .orElse("Warmest year: no station met the coverage threshold in all three years");
            System.out.println(warmestYear);



            // daily top 10, stations
            Comparator<WeatherRecord> hottestFirst =
                    (Comparator<WeatherRecord> & Serializable) (a, b) -> {
                        int byTemp = Double.compare(b.maxTempC, a.maxTempC);
                        if (byTemp != 0) {
                            return byTemp;
                        }
                        int byDate = a.date.compareTo(b.date);
                        return byDate != 0 ? byDate : a.stationId.compareTo(b.stationId);
                    };

            List<WeatherRecord> topMaxStations = cleaned
                    .filter(row -> row.maxTempC != null)
                    .mapToPair(row -> new Tuple2<>(row.stationId, row))
                    .reduceByKey((a, b) -> hottestFirst.compare(a, b) <= 0 ? a : b)
                    .values()
                    .takeOrdered(10, hottestFirst);

            System.out.println("\nTop 10 stations by daily maximum temperature");
            System.out.println("rank | station_id | station_name | country_name | date | temp_max_c");

            int rank = 1;
            for (WeatherRecord row : topMaxStations) {
                System.out.printf(Locale.ROOT, "%d | %s | %s | %s | %s | %.2f%n",
                        rank++, row.stationId, row.stationName, row.countryName,
                        row.date, row.maxTempC);
            }



            runPrecipitationAnalysis(sc, cleaned, outputDirectory, warmestYear);

            System.out.println("Open the Spark UI, then press Enter.");
            System.in.read();
        }
    }

    private static void runPrecipitationAnalysis(JavaSparkContext sc, JavaRDD<WeatherRecord> cleaned,
                                                 Path outputDirectory, String warmestYear)
            throws IOException {
        sc.setJobDescription("Seasonal precipitation by country");
        JavaPairRDD<Tuple2<String, String>, Tuple2<Double, Long>> reportedTotals =
                PrecipitationAnalysis.reportedTotals(cleaned).persist(StorageLevel.MEMORY_AND_DISK());
        try {
            List<Tuple2<Tuple2<String, String>, Tuple2<Double, Long>>> seasonalTotals =
                    PrecipitationAnalysis.seasonalTotals(reportedTotals).coalesce(1).collect();
            sc.setJobDescription("Wettest country");
            Optional<Tuple2<String, Tuple2<Double, Long>>> wettest =
                    PrecipitationAnalysis.wettestCountry(reportedTotals);
            PrecipitationOutput.write(outputDirectory, seasonalTotals, wettest, warmestYear);
        } finally {
            reportedTotals.unpersist();
        }
    }

    private static <K> JavaPairRDD<K, Double> temperatureTrends(
            JavaPairRDD<K, Tuple2<Integer, Double>> yearlyPoints) {
        return yearlyPoints
                .filter(entry -> entry._2()._1() >= 2022 && entry._2()._1() <= 2024)
                .mapValues(point -> {
                    double x = point._1() - 2022;
                    double y = point._2();

                    return new double[]{1.0, x, y, x * x, x * y};
                })
                .reduceByKey((a, b) -> new double[]{
                        a[0] + b[0],
                        a[1] + b[1],
                        a[2] + b[2],
                        a[3] + b[3],
                        a[4] + b[4]
                })
                .filter(entry -> entry._2()[0] == 3)
                .mapValues(sums -> {
                    double n = sums[0];
                    double sumX = sums[1];
                    double sumY = sums[2];
                    double sumXX = sums[3];
                    double sumXY = sums[4];

                    return (n * sumXY - sumX * sumY)
                            / (n * sumXX - sumX * sumX);
                });
    }
}
