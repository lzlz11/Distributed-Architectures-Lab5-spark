package org.example;

import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import scala.Tuple2;

import java.io.Serializable;
import java.util.Comparator;
import java.util.Optional;

final class PrecipitationAnalysis {
    private static final String[] SEASONS = {"winter", "spring", "summer", "autumn"};
    private static final String UNKNOWN_SEASON = "unclassified";

    static JavaPairRDD<Tuple2<String, String>, Tuple2<Double, Long>> reportedTotals(
            JavaRDD<WeatherRecord> cleaned) {
        return cleaned.filter(row -> row.precipMm != null)
                .mapToPair(row -> new Tuple2<>(
                        new Tuple2<>(row.countryName, seasonOf(row.date.getMonthValue(), row.latitude)),
                        new Tuple2<>(row.precipMm, 1L)))
                .reduceByKey(PrecipitationAnalysis::addTotals);
    }

    static JavaPairRDD<Tuple2<String, String>, Tuple2<Double, Long>> seasonalTotals(
            JavaPairRDD<Tuple2<String, String>, Tuple2<Double, Long>> reportedTotals) {
        return reportedTotals.filter(entry -> !UNKNOWN_SEASON.equals(entry._1()._2()));
    }

    static Optional<Tuple2<String, Tuple2<Double, Long>>> wettestCountry(
            JavaPairRDD<Tuple2<String, String>, Tuple2<Double, Long>> reportedTotals) {
        Comparator<Tuple2<String, Tuple2<Double, Long>>> wettestFirst =
                (Comparator<Tuple2<String, Tuple2<Double, Long>>> & Serializable) (a, b) -> {
                    int byAverage = Double.compare(averageMm(b._2()), averageMm(a._2()));
                    return byAverage == 0 ? a._1().compareTo(b._1()) : byAverage;
                };

        return reportedTotals
                .mapToPair(entry -> new Tuple2<>(entry._1()._1(), entry._2()))
                .reduceByKey(PrecipitationAnalysis::addTotals)
                .takeOrdered(1, wettestFirst).stream().findFirst();
    }

    static double averageMm(Tuple2<Double, Long> totals) {
        return totals._1() / totals._2();
    }

    private static Tuple2<Double, Long> addTotals(Tuple2<Double, Long> a, Tuple2<Double, Long> b) {
        return new Tuple2<>(a._1() + b._1(), a._2() + b._2());
    }

    private static String seasonOf(int month, Double latitude) {
        if (latitude == null) {
            return UNKNOWN_SEASON;
        }
        int index = (month % 12) / 3;
        return SEASONS[latitude < 0 ? (index + 2) % 4 : index];
    }
}
