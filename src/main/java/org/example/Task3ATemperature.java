package org.example;

import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import static org.example.Task4SaveResults.csv;
import static org.example.Task4SaveResults.round;

/**
 * Task 3.A - Temperature, in the order of the subject:
 * <ol>
 *   <li>3A.1 monthly and yearly average temperature per station and per country</li>
 *   <li>3A.2 trend (C per year) per station and per country: least-squares slope of the yearly means</li>
 *   <li>3A.3 top 10 warming / cooling countries, and the warmest year (consistent set of stations)</li>
 *   <li>3A.4 top 10 stations by daily maximum temperature</li>
 * </ol>
 * Every average is sum / count, combined with reduceByKey (never an average of averages).
 */
final class Task3ATemperature {

    // ---- thresholds (documented in the README) ----
    static final int MIN_DAYS_PER_MONTH = 20;        // a station-month is shown only with >= 20 valid days
    static final int MIN_DAYS_PER_YEAR = 300;        // a station-year is valid only with >= 300 valid days
    static final int MIN_STATIONS_PER_COUNTRY = 3;   // a country is ranked only with >= 3 consistent stations
    // a country-month / country-year is shown only with at least this many station-days (all its stations pooled)
    static final int MIN_STATION_DAYS_PER_COUNTRY_MONTH = 20;
    static final int MIN_STATION_DAYS_PER_COUNTRY_YEAR = 300;
    static final int TOP_N = 10;

    // ---- RDD keys and values ----
    record StationMonth(Station station, int year, int month) implements Serializable {
    }

    record StationYear(Station station, int year) implements Serializable {
    }

    record CountryMonth(String country, int year, int month) implements Serializable {
    }

    record YearPoint(int year, double value) implements Serializable {
    }

    /** Sums needed by the least-squares slope: n, sum x, sum y, sum x^2, sum xy (x = year - 2000). */
    record LeastSquares(long n, double sx, double sy, double sxx, double sxy) implements Serializable {
        static LeastSquares of(YearPoint p) {
            double x = p.year() - 2000;
            double y = p.value();
            return new LeastSquares(1, x, y, x * x, x * y);
        }

        LeastSquares plus(LeastSquares o) {
            return new LeastSquares(n + o.n, sx + o.sx, sy + o.sy, sxx + o.sxx, sxy + o.sxy);
        }

        double slope() {
            return (n * sxy - sx * sy) / (n * sxx - sx * sx);
        }
    }

    private Task3ATemperature() {
    }

    /** Runs 3.A, writes its files, and returns the "warmest year" line for summary.txt. */
    static String run(JavaSparkContext sc, JavaRDD<WeatherDay> days, Task4SaveResults out) throws IOException {
        JavaRDD<WeatherDay> withTemp = days.filter(d -> d.tempC() != null);

        // ===================== 3A.1 Monthly and yearly averages =====================
        JavaPairRDD<StationMonth, SumCount> stationMonthly = monthlyPerStation(withTemp);
        sc.setJobDescription("3A.1 monthly average temperature per station");
        out.writeCsv("temp_monthly",
                "country_name,station_id,station_name,year,month,avg_temp_c,n_days",
                stationMonthly
                        .filter(e -> e._2().count() >= MIN_DAYS_PER_MONTH)
                        .map(e -> csv(e._1().station().country(), e._1().station().id(),
                                e._1().station().name(), e._1().year(), String.format("%02d", e._1().month()),
                                round(e._2().mean(), 2), e._2().count())));

        JavaPairRDD<CountryMonth, SumCount> countryMonthly = monthlyPerCountry(stationMonthly);
        sc.setJobDescription("3A.1 monthly average temperature per country");
        out.writeCsv("temp_monthly_country",
                "country_name,year,month,avg_temp_c,n_station_days",
                countryMonthly
                        .filter(e -> e._2().count() >= MIN_STATION_DAYS_PER_COUNTRY_MONTH)
                        .map(e -> csv(e._1().country(), e._1().year(),
                                String.format("%02d", e._1().month()), round(e._2().mean(), 2), e._2().count())));

        JavaPairRDD<StationYear, SumCount> stationYearly = yearlyPerStation(stationMonthly);
        sc.setJobDescription("3A.1 yearly average temperature per station");
        out.writeCsv("temp_yearly_station",
                "country_name,station_id,station_name,year,avg_temp_c,n_days",
                stationYearly
                        .filter(e -> e._2().count() >= MIN_DAYS_PER_YEAR)
                        .map(e -> csv(e._1().station().country(), e._1().station().id(),
                                e._1().station().name(), e._1().year(), round(e._2().mean(), 2), e._2().count())));

        JavaPairRDD<CountryYear, SumCount> countryYearly = yearlyPerCountry(countryMonthly);
        sc.setJobDescription("3A.1 yearly average temperature per country");
        out.writeCsv("temp_yearly_country",
                "country_name,year,avg_temp_c,n_station_days",
                countryYearly
                        .filter(e -> e._2().count() >= MIN_STATION_DAYS_PER_COUNTRY_YEAR)
                        .map(e -> csv(e._1().country(), e._1().year(),
                                round(e._2().mean(), 2), e._2().count())));

        // ===================== consistent set of stations =====================
        // A trend or a "warmest year" is only meaningful when every year uses the same stations:
        // keep the stations that have a valid year (>= 300 days) in EVERY year of the input.
        sc.setJobDescription("3A.2 years present in the input");
        List<Integer> years = new ArrayList<>(stationYearly.map(e -> e._1().year())
                .distinct()   // SHUFFLE -> new stage: duplicates of one year must meet in one task
                .collect());
        years.sort(Integer::compareTo);
        JavaPairRDD<Station, Tuple2<Integer, SumCount>> consistent = consistentStationYears(stationYearly, years.size());

        // ===================== 3A.2 Trend + 3A.3 top 10 warming / cooling =====================
        if (years.size() < 2) {
            System.out.println("\n3A.2 trend skipped: it needs at least 2 years, input has " + years);
        } else {
            System.out.println("\n3A.2 note: " + years.size() + " yearly points give a tendency, not a climate trend.");

            JavaPairRDD<Station, Double> stationTrend =
                    slope(consistent.mapValues(v -> new YearPoint(v._1(), v._2().mean())));
            sc.setJobDescription("3A.2 trend per station");
            out.writeCsv("temp_yearly_trend_station",
                    "country_name,station_id,station_name,n_years,trend_c_per_year",
                    stationTrend.map(e -> csv(e._1().country(), e._1().id(), e._1().name(),
                            years.size(), round(e._2(), 4))));

            JavaPairRDD<String, Tuple2<Double, Long>> countryTrend = trendPerCountry(consistent);
            sc.setJobDescription("3A.2 trend per country");
            out.writeCsv("temp_yearly_trend",
                    "country_name,n_years,n_stations,trend_c_per_year",
                    countryTrend.map(e -> csv(e._1(), years.size(), e._2()._2(), round(e._2()._1(), 4))));

            sc.setJobDescription("3A.3 top 10 warming and cooling countries");
            out.writeCsv("temp_trend_top10",
                    "direction,rank,country_name,n_stations,trend_c_per_year",
                    topWarmingAndCooling(countryTrend));
        }

        // ===================== 3A.3 Warmest year =====================
        sc.setJobDescription("3A.3 warmest year (consistent stations)");
        String warmestYear = warmestYear(consistent, out);

        // ===================== 3A.4 Top 10 stations by daily maximum =====================
        sc.setJobDescription("3A.4 top 10 stations by daily maximum temperature");
        out.writeCsv("top_max_temp_stations",
                "rank,station_id,station_name,country_name,date,temp_max_c",
                topMaxTemperatureStations(days));

        return warmestYear;
    }

    // ---------------------------------------------------------------- 3A.1

    /** (station, year, month) -> (sum of daily mean temperatures, number of days). */
    static JavaPairRDD<StationMonth, SumCount> monthlyPerStation(JavaRDD<WeatherDay> withTemp) {
        return withTemp
                .mapToPair(d -> new Tuple2<>(new StationMonth(d.station(), d.year(), d.month()),
                        SumCount.of(d.tempC())))
                .reduceByKey(SumCount::plus);   // SHUFFLE -> new stage: all days of one station-month meet
    }

    /** Re-key the station-month sums by country: sums and counts are added (pooled station-days). */
    static JavaPairRDD<CountryMonth, SumCount> monthlyPerCountry(JavaPairRDD<StationMonth, SumCount> stationMonthly) {
        return stationMonthly
                .mapToPair(e -> new Tuple2<>(new CountryMonth(e._1().station().country(),
                        e._1().year(), e._1().month()), e._2()))
                .reduceByKey(SumCount::plus);   // SHUFFLE -> new stage: new key = country
    }

    static JavaPairRDD<StationYear, SumCount> yearlyPerStation(JavaPairRDD<StationMonth, SumCount> stationMonthly) {
        return stationMonthly
                .mapToPair(e -> new Tuple2<>(new StationYear(e._1().station(), e._1().year()), e._2()))
                .reduceByKey(SumCount::plus);   // SHUFFLE -> new stage: 12 months of one station-year meet
    }

    static JavaPairRDD<CountryYear, SumCount> yearlyPerCountry(JavaPairRDD<CountryMonth, SumCount> countryMonthly) {
        return countryMonthly
                .mapToPair(e -> new Tuple2<>(new CountryYear(e._1().country(), e._1().year()), e._2()))
                .reduceByKey(SumCount::plus);   // SHUFFLE -> new stage: 12 months of one country-year meet
    }

    // ---------------------------------------------------------------- consistent stations

    /** Valid station-years (>= 300 days) of the stations that are valid in all nYears years. */
    static JavaPairRDD<Station, Tuple2<Integer, SumCount>> consistentStationYears(
            JavaPairRDD<StationYear, SumCount> stationYearly, int nYears) {
        JavaPairRDD<Station, Tuple2<Integer, SumCount>> validYears = stationYearly
                .filter(e -> e._2().count() >= MIN_DAYS_PER_YEAR)
                .mapToPair(e -> new Tuple2<>(e._1().station(), new Tuple2<>(e._1().year(), e._2())));

        JavaPairRDD<Station, Integer> completeStations = validYears
                .mapValues(v -> 1)
                .reduceByKey(Integer::sum)   // SHUFFLE -> new stage: count the valid years of each station
                .filter(e -> e._2() == nYears);

        return validYears
                .join(completeStations)      // SHUFFLE -> new stage: both RDDs are partitioned by station
                .mapValues(v -> v._1());
    }

    // ---------------------------------------------------------------- 3A.2

    /** Least-squares slope of the yearly points of each key (C per year). */
    static <K> JavaPairRDD<K, Double> slope(JavaPairRDD<K, YearPoint> points) {
        return points
                .mapValues(LeastSquares::of)
                .reduceByKey(LeastSquares::plus)   // SHUFFLE -> new stage: all yearly points of one key meet
                .mapValues(LeastSquares::slope);
    }

    /** country -> (trend in C per year, number of consistent stations). */
    static JavaPairRDD<String, Tuple2<Double, Long>> trendPerCountry(
            JavaPairRDD<Station, Tuple2<Integer, SumCount>> consistent) {
        // yearly mean of the country = pooled sum / count of its consistent stations
        JavaPairRDD<String, YearPoint> countryPoints = consistent
                .mapToPair(e -> new Tuple2<>(new CountryYear(e._1().country(), e._2()._1()), e._2()._2()))
                .reduceByKey(SumCount::plus)   // SHUFFLE -> new stage: stations of one country-year meet
                .mapToPair(e -> new Tuple2<>(e._1().country(), new YearPoint(e._1().year(), e._2().mean())));

        JavaPairRDD<String, Long> stationsPerCountry = consistent
                .keys()
                .distinct()                    // SHUFFLE -> one element per station
                .mapToPair(s -> new Tuple2<>(s.country(), 1L))
                .reduceByKey(Long::sum);       // SHUFFLE -> stations counted per country

        return slope(countryPoints)
                .join(stationsPerCountry);     // SHUFFLE -> trend and station count side by side
    }

    // ---------------------------------------------------------------- 3A.3

    static List<String> topWarmingAndCooling(JavaPairRDD<String, Tuple2<Double, Long>> countryTrend) {
        JavaPairRDD<String, Tuple2<Double, Long>> ranked =
                countryTrend.filter(e -> e._2()._2() >= MIN_STATIONS_PER_COUNTRY);

        Comparator<Tuple2<String, Tuple2<Double, Long>>> warmingFirst = new ByTrend(true);
        Comparator<Tuple2<String, Tuple2<Double, Long>>> coolingFirst = new ByTrend(false);

        List<String> rows = new ArrayList<>();
        int rank = 1;
        for (Tuple2<String, Tuple2<Double, Long>> e : ranked.filter(e -> e._2()._1() > 0)
                .takeOrdered(TOP_N, warmingFirst)) {
            rows.add(csv("warming", rank++, e._1(), e._2()._2(), round(e._2()._1(), 4)));
        }
        rank = 1;
        for (Tuple2<String, Tuple2<Double, Long>> e : ranked.filter(e -> e._2()._1() < 0)
                .takeOrdered(TOP_N, coolingFirst)) {
            rows.add(csv("cooling", rank++, e._1(), e._2()._2(), round(e._2()._1(), 4)));
        }
        return rows;
    }

    /** Yearly mean of the consistent stations (pooled sum / count); the warmest one goes to summary.txt. */
    static String warmestYear(JavaPairRDD<Station, Tuple2<Integer, SumCount>> consistent,
                              Task4SaveResults out) throws IOException {
        List<Tuple2<Integer, SumCount>> perYear = new ArrayList<>(consistent
                .mapToPair(e -> e._2())
                .reduceByKey(SumCount::plus)   // SHUFFLE -> new stage: all stations of one year meet
                .collect());
        perYear.sort(Comparator.comparing(Tuple2::_1));

        long nStations = consistent.keys().distinct().count();   // distinct = SHUFFLE
        List<String> rows = new ArrayList<>();
        for (Tuple2<Integer, SumCount> e : perYear) {
            rows.add(csv(e._1(), round(e._2().mean(), 3), nStations, e._2().count()));
        }
        out.writeCsv("temp_yearly_consistent_stations", "year,avg_temp_c,n_stations,n_station_days", rows);

        return perYear.stream()
                .max(Comparator.comparingDouble(e -> e._2().mean()))
                .map(e -> String.format(java.util.Locale.ROOT,
                        "Warmest year: %d (%.3f C, mean of %d stations valid in every year)",
                        e._1(), e._2().mean(), nStations))
                .orElse("Warmest year: no station has >= " + MIN_DAYS_PER_YEAR + " valid days in every year");
    }

    // ---------------------------------------------------------------- 3A.4

    /** For each station its hottest day (reduceByKey), then the 10 hottest stations (takeOrdered). */
    static List<String> topMaxTemperatureStations(JavaRDD<WeatherDay> days) {
        Comparator<WeatherDay> hottestFirst = new HottestFirst();
        List<WeatherDay> top = days
                .filter(d -> d.maxTempC() != null)
                .mapToPair(d -> new Tuple2<>(d.stationId(), d))
                .reduceByKey((a, b) -> hottestFirst.compare(a, b) <= 0 ? a : b)   // SHUFFLE: one hottest day per station
                .values()
                .takeOrdered(TOP_N, hottestFirst);

        List<String> rows = new ArrayList<>();
        int rank = 1;
        for (WeatherDay d : top) {
            rows.add(csv(rank++, d.stationId(), d.stationName(), d.countryName(), d.date(),
                    round(d.maxTempC(), 2)));
        }
        return rows;
    }

    // ---- comparators must be Serializable because takeOrdered sends them to the executors ----

    private static final class ByTrend implements Comparator<Tuple2<String, Tuple2<Double, Long>>>, Serializable {
        private final boolean warmingFirst;

        ByTrend(boolean warmingFirst) {
            this.warmingFirst = warmingFirst;
        }

        @Override
        public int compare(Tuple2<String, Tuple2<Double, Long>> a, Tuple2<String, Tuple2<Double, Long>> b) {
            int byTrend = warmingFirst ? Double.compare(b._2()._1(), a._2()._1())
                    : Double.compare(a._2()._1(), b._2()._1());
            return byTrend != 0 ? byTrend : a._1().compareTo(b._1());
        }
    }

    private static final class HottestFirst implements Comparator<WeatherDay>, Serializable {
        @Override
        public int compare(WeatherDay a, WeatherDay b) {
            int byTemp = Double.compare(b.maxTempC(), a.maxTempC());
            if (byTemp != 0) {
                return byTemp;
            }
            int byDate = a.date().compareTo(b.date());
            return byDate != 0 ? byDate : a.stationId().compareTo(b.stationId());
        }
    }
}
