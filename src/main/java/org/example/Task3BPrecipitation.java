package org.example;

import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;

import java.io.IOException;
import java.io.Serializable;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;

import static org.example.Task4SaveResults.csv;
import static org.example.Task4SaveResults.round;

/**
 * Task 3.B - Precipitation.
 * <ol>
 *   <li>3B.1 seasonal average daily precipitation (mm) per country</li>
 *   <li>3B.2 wettest country</li>
 * </ol>
 * Days without a report: only reported days count. PRCP = 99.99 or PRCP_ATTRIBUTES = I is missing
 * (removed from both the sum and the count); a reported 0 is a dry day and is counted.
 * One observation = one station on one date, so the average is per reported station-day.
 */
final class Task3BPrecipitation {

    // A country with very few reported days (e.g. 2 days of one station) would be an artefact in the ranking.
    static final int MIN_REPORTED_DAYS_FOR_WETTEST = 365;

    record CountrySeason(String country, String season) implements Serializable {
    }

    private Task3BPrecipitation() {
    }

    /** Runs 3.B, writes precip_seasonal.csv, returns the "wettest country" line for summary.txt. */
    static String run(JavaSparkContext sc, JavaRDD<WeatherDay> days, Task4SaveResults out) throws IOException {
        JavaRDD<WeatherDay> reported = days.filter(d -> d.precipMm() != null);

        // ===================== 3B.1 Seasonal average per country =====================
        sc.setJobDescription("3B.1 seasonal precipitation per country");
        out.writeCsv("precip_seasonal",
                "country_name,season,avg_daily_precip_mm,n_days",
                seasonalTotals(reported)
                        .map(e -> csv(e._1().country(), e._1().season(),
                                round(e._2().mean(), 4), e._2().count())));

        // ===================== 3B.2 Wettest country =====================
        // All reported days count here, also those of stations without a valid latitude (no season).
        // Only countries with >= MIN_REPORTED_DAYS_FOR_WETTEST reported station-days are ranked.
        sc.setJobDescription("3B.2 wettest country");
        List<Tuple2<String, SumCount>> wettest = reported
                .mapToPair(d -> new Tuple2<>(d.countryName(), SumCount.of(d.precipMm())))
                .reduceByKey(SumCount::plus)   // SHUFFLE -> new stage: all reported days of one country meet
                .filter(e -> e._2().count() >= MIN_REPORTED_DAYS_FOR_WETTEST)
                .takeOrdered(5, new WettestFirst());

        System.out.println("\n3B.2 five wettest countries (mm per reported station-day, >= "
                + MIN_REPORTED_DAYS_FOR_WETTEST + " reported days)");
        wettest.forEach(e -> System.out.printf(Locale.ROOT, "  %s  %.3f mm  (n_days=%d)%n",
                e._1(), e._2().mean(), e._2().count()));

        return wettest.isEmpty() ? "Wettest country: no reported precipitation"
                : String.format(Locale.ROOT,
                "Wettest country: %s (%.4f mm per reported station-day, n_days=%d)",
                wettest.get(0)._1(), wettest.get(0)._2().mean(), wettest.get(0)._2().count());
    }

    /** (country, season) -> (sum of mm, number of reported days); days without latitude have no season. */
    static JavaPairRDD<CountrySeason, SumCount> seasonalTotals(JavaRDD<WeatherDay> reported) {
        return reported
                .filter(d -> d.season() != null)
                .mapToPair(d -> new Tuple2<>(new CountrySeason(d.countryName(), d.season()),
                        SumCount.of(d.precipMm())))
                .reduceByKey(SumCount::plus);   // SHUFFLE -> new stage: all days of one country-season meet
    }

    /** Highest average first; ties ordered by country name. Serializable: sent to the executors. */
    private static final class WettestFirst implements Comparator<Tuple2<String, SumCount>>, Serializable {
        @Override
        public int compare(Tuple2<String, SumCount> a, Tuple2<String, SumCount> b) {
            int byAverage = Double.compare(b._2().mean(), a._2().mean());
            return byAverage != 0 ? byAverage : a._1().compareTo(b._1());
        }
    }
}
