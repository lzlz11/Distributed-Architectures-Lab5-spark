package org.example;

import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;

import java.io.IOException;
import java.io.Serializable;
import java.util.Comparator;
import java.util.Locale;

import static org.example.Task4SaveResults.csv;
import static org.example.Task4SaveResults.round;

/**
 * Task 3.C - Extreme events per country and year.
 * <ol>
 *   <li>3C.1 number of station-days with heat, high wind, heavy rain, thunder, snow/ice, hail, tornado</li>
 *   <li>3C.2 highest gust (value, station, country, date)</li>
 * </ol>
 * A count is a number of station-days (one station on one date), so n_station_days is also written
 * to compare countries with many and few stations.
 */
final class Task3CExtremes {

    // ---- thresholds (documented in the README) ----
    static final double HEAT_DAY_MAX_C = 40.0;                                       // MAX >= 40 C
    static final double WIND_DAY_GUST_KNOTS = 34.0;                                  // GUST >= 34 kn
    static final double WIND_DAY_GUST_KMH = WIND_DAY_GUST_KNOTS * Task1LoadAndClean.KMH_PER_KNOT; // = 63 km/h
    static final double HEAVY_RAIN_MM = 50.0;                                        // PRCP >= 50 mm

    /** Counters of one country-year; adding two of them is associative (usable in reduceByKey). */
    record ExtremeCounts(long stationDays, long heat, long wind, long heavyRain,
                         long thunder, long snowIce, long hail, long tornado) implements Serializable {

        static ExtremeCounts of(WeatherDay d) {
            return new ExtremeCounts(1,
                    d.maxTempC() != null && d.maxTempC() >= HEAT_DAY_MAX_C ? 1 : 0,
                    d.gustKmh() != null && d.gustKmh() >= WIND_DAY_GUST_KMH ? 1 : 0,
                    d.precipMm() != null && d.precipMm() >= HEAVY_RAIN_MM ? 1 : 0,
                    d.thunder() ? 1 : 0,
                    d.snowIce() ? 1 : 0,
                    d.hail() ? 1 : 0,
                    d.tornado() ? 1 : 0);
        }

        ExtremeCounts plus(ExtremeCounts o) {
            return new ExtremeCounts(stationDays + o.stationDays, heat + o.heat, wind + o.wind,
                    heavyRain + o.heavyRain, thunder + o.thunder, snowIce + o.snowIce,
                    hail + o.hail, tornado + o.tornado);
        }
    }

    private Task3CExtremes() {
    }

    /** Runs 3.C, writes extremes_by_country.csv, returns the "highest gust" line for summary.txt. */
    static String run(JavaSparkContext sc, JavaRDD<WeatherDay> days, Task4SaveResults out) throws IOException {

        // ===================== 3C.1 Extreme days per country and year =====================
        sc.setJobDescription("3C.1 extreme-event days per country and year");
        out.writeCsv("extremes_by_country",
                "country_name,year,n_station_days,heat_days_max_ge_40c,wind_days_gust_ge_63kmh,"
                        + "heavy_rain_days_ge_50mm,thunder_days,snow_ice_days,hail_days,tornado_days",
                days.mapToPair(d -> new Tuple2<>(new CountryYear(d.countryName(), d.year()), ExtremeCounts.of(d)))
                        .reduceByKey(ExtremeCounts::plus)   // SHUFFLE -> new stage: all days of one country-year meet
                        .map(e -> csv(e._1().country(), e._1().year(), e._2().stationDays(),
                                e._2().heat(), e._2().wind(), e._2().heavyRain(), e._2().thunder(),
                                e._2().snowIce(), e._2().hail(), e._2().tornado())));

        // ===================== 3C.2 Highest gust =====================
        // max() is an action without shuffle: each task keeps its maximum, the driver compares them.
        sc.setJobDescription("3C.2 highest gust");
        JavaRDD<WeatherDay> withGust = days.filter(d -> d.gustKmh() != null);
        if (withGust.isEmpty()) {
            return "Highest gust: no reported gust";
        }
        WeatherDay highest = withGust.max(new ByGust());
        String line = String.format(Locale.ROOT,
                "Highest gust: %s km/h (%s kn) at %s (%s), %s, on %s",
                round(highest.gustKmh(), 1), round(highest.gustKmh() / Task1LoadAndClean.KMH_PER_KNOT, 1),
                highest.stationName(), highest.stationId(), highest.countryName(), highest.date());
        System.out.println("\n3C.2 " + line);
        return line;
    }

    private static final class ByGust implements Comparator<WeatherDay>, Serializable {
        @Override
        public int compare(WeatherDay a, WeatherDay b) {
            int byGust = Double.compare(a.gustKmh(), b.gustKmh());
            return byGust != 0 ? byGust : b.date().compareTo(a.date());
        }
    }
}
