package org.example;

import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.Function;
import org.apache.spark.util.StatCounter;
import scala.Tuple2;

import java.io.IOException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

/**
 * Validating the results (section "Validating your results" of the subject).
 * Every check is printed and written to validation.txt.
 * <ol>
 *   <li>V1 plausible ranges of each converted field</li>
 *   <li>V2 temp_min &lt;= temp_avg &lt;= temp_max</li>
 *   <li>V3 complete years and coverage (first / last date, valid station-years)</li>
 *   <li>V4 hemisphere: Australia must be warmest in Dec-Feb</li>
 *   <li>V5 known stations: annual mean of Lisbon and Oslo vs public climate normals</li>
 *   <li>V6 country mapping: 5 stations to check by hand (unmapped codes are in unmapped_codes.csv)</li>
 *   <li>V7 country codes that change between years (FIPS in 2022-2023, some ISO codes in 2024)</li>
 * </ol>
 */
final class Validation {

    private Validation() {
    }

    /**
     * @param references  reference of each station (Task 2), or null with the option --raw-codes
     * @param codeChanges number of lines of country_code_changes.csv
     */
    static void run(JavaSparkContext sc, JavaRDD<WeatherDay> allDays, JavaRDD<WeatherDay> days,
                    Task4SaveResults out, Map<String, Task2Enrich.StationReference> references,
                    int codeChanges) throws IOException {
        List<String> report = new ArrayList<>();

        // ===================== V1 Plausible ranges =====================
        sc.setJobDescription("Validation V1 ranges of converted fields");
        report.add("V1 ranges of converted fields (sentinels must not appear; temp in [-90, 57] C expected)");
        report.add(range("temp_c", allDays, WeatherDay::tempC));
        report.add(range("temp_max_c", allDays, WeatherDay::maxTempC));
        report.add(range("temp_min_c", allDays, WeatherDay::minTempC));
        report.add(range("precip_mm", allDays, WeatherDay::precipMm));
        report.add(range("gust_kmh", allDays, WeatherDay::gustKmh));
        report.add("  daily precipitation > 500 mm (to investigate): "
                + allDays.filter(d -> d.precipMm() != null && d.precipMm() > 500).count());
        report.add("  gust > 150 kn = 277.8 km/h (to investigate): "
                + allDays.filter(d -> d.gustKmh() != null && d.gustKmh() > 150 * Task1LoadAndClean.KMH_PER_KNOT).count());

        // ===================== V2 min <= avg <= max =====================
        sc.setJobDescription("Validation V2 temp_min <= temp_avg <= temp_max");
        JavaRDD<WeatherDay> allThree = allDays.filter(d ->
                d.tempC() != null && d.maxTempC() != null && d.minTempC() != null);
        long withAllThree = allThree.count();
        long violations = allThree.filter(d -> d.minTempC() > d.tempC() || d.tempC() > d.maxTempC()).count();
        report.add("");
        report.add(String.format(Locale.ROOT,
                "V2 days with TEMP, MAX and MIN: %d, violating min <= avg <= max: %d (%.3f %%)",
                withAllThree, violations, 100.0 * violations / Math.max(1, withAllThree)));

        // ===================== V3 Complete years and coverage =====================
        sc.setJobDescription("Validation V3 coverage per year");
        report.add("");
        report.add("V3 coverage per year: first date, last date, station-years, station-years with >= "
                + Task3ATemperature.MIN_DAYS_PER_YEAR + " valid TEMP days");
        List<Tuple2<Integer, Tuple2<LocalDate, LocalDate>>> firstLast = new ArrayList<>(allDays
                .mapToPair(d -> new Tuple2<>(d.year(), new Tuple2<>(d.date(), d.date())))
                .reduceByKey((a, b) -> new Tuple2<>(   // SHUFFLE -> one first/last date per year
                        a._1().isBefore(b._1()) ? a._1() : b._1(),
                        a._2().isAfter(b._2()) ? a._2() : b._2()))
                .collect());
        firstLast.sort(Comparator.comparing(Tuple2::_1));
        List<Tuple2<Integer, Tuple2<Long, Long>>> stationYears = new ArrayList<>(days
                .filter(d -> d.tempC() != null)
                .mapToPair(d -> new Tuple2<>(new Tuple2<>(d.stationId(), d.year()), 1L))
                .reduceByKey(Long::sum)               // SHUFFLE -> valid days per station-year
                .mapToPair(e -> new Tuple2<>(e._1()._2(),
                        new Tuple2<>(1L, e._2() >= Task3ATemperature.MIN_DAYS_PER_YEAR ? 1L : 0L)))
                .reduceByKey((a, b) -> new Tuple2<>(a._1() + b._1(), a._2() + b._2()))   // SHUFFLE -> per year
                .collect());
        stationYears.sort(Comparator.comparing(Tuple2::_1));
        for (Tuple2<Integer, Tuple2<LocalDate, LocalDate>> y : firstLast) {
            Tuple2<Long, Long> counts = stationYears.stream().filter(s -> s._1().equals(y._1()))
                    .map(Tuple2::_2).findFirst().orElse(new Tuple2<>(0L, 0L));
            boolean complete = y._2()._1().getDayOfYear() == 1
                    && y._2()._2().equals(LocalDate.of(y._1(), 12, 31));
            report.add(String.format(Locale.ROOT, "  %d: %s .. %s (%s), station-years %d, valid %d",
                    y._1(), y._2()._1(), y._2()._2(), complete ? "complete" : "INCOMPLETE",
                    counts._1(), counts._2()));
        }

        // ===================== V4 Hemisphere =====================
        sc.setJobDescription("Validation V4 Australia warmest in Dec-Feb");
        report.add("");
        report.add("V4 hemisphere check (calendar months, all stations of the country):");
        for (String country : new String[]{"AUSTRALIA", "NORWAY"}) {
            JavaRDD<WeatherDay> c = days.filter(d -> d.countryName().equals(country) && d.tempC() != null);
            double djf = c.filter(d -> d.month() == 12 || d.month() <= 2).mapToDouble(WeatherDay::tempC).mean();
            double jja = c.filter(d -> d.month() >= 6 && d.month() <= 8).mapToDouble(WeatherDay::tempC).mean();
            report.add(String.format(Locale.ROOT, "  %s: Dec-Feb %.2f C, Jun-Aug %.2f C -> warmest in %s",
                    country, djf, jja, djf > jja ? "Dec-Feb" : "Jun-Aug"));
        }

        // ===================== V5 Known stations =====================
        sc.setJobDescription("Validation V5 annual mean of Lisbon and Oslo");
        report.add("");
        report.add("V5 known stations, annual mean (normals 1991-2020: Lisbon about 17-18 C, Oslo about 6-7 C):");
        List<Tuple2<Tuple2<String, Integer>, SumCount>> known = new ArrayList<>(days
                .filter(d -> d.tempC() != null
                        && ((d.countryName().equals("PORTUGAL") && d.stationName().contains("LISBOA"))
                        || (d.countryName().equals("NORWAY") && d.stationName().contains("OSLO"))))
                .mapToPair(d -> new Tuple2<>(new Tuple2<>(d.stationName(), d.year()), SumCount.of(d.tempC())))
                .reduceByKey(SumCount::plus)   // SHUFFLE -> one mean per station-year
                .collect());
        known.sort(Comparator.comparing((Tuple2<Tuple2<String, Integer>, SumCount> e) -> e._1()._1())
                .thenComparing(e -> e._1()._2()));
        for (Tuple2<Tuple2<String, Integer>, SumCount> e : known) {
            report.add(String.format(Locale.ROOT, "  %-30s %d  %.2f C  (n_days=%d)",
                    e._1()._1(), e._1()._2(), e._2().mean(), e._2().count()));
        }

        // ===================== V6 Country mapping =====================
        sc.setJobDescription("Validation V6 five stations to check by hand");
        report.add("");
        report.add("V6 five stations: code -> country to check by hand (FIPS, not ISO)");
        days.map(d -> String.format("  %s | %s | code %s -> %s",
                        d.stationId(), d.stationName(), d.countryCode(), d.countryName()))
                .distinct()   // SHUFFLE -> one line per station
                .takeSample(false, 5, 42L)
                .forEach(report::add);

        // ===================== V7 Country codes that change between years =====================
        // No Spark job here: the station references were already collected on the driver in Task 2.
        report.add("");
        if (references == null) {
            report.add("V7 option --raw-codes: each record uses the code written in its own NAME, "
                    + "codes that change between years are NOT corrected");
        } else {
            report.add("V7 country codes: the reference code of a station is the code of its earliest record");
            report.add("  stations in the input: " + references.size());
            report.add("  station/code pairs that differ from the reference code: " + codeChanges
                    + " (see country_code_changes.csv)");
            int lastYear = firstLast.stream().mapToInt(Tuple2::_1).max().orElse(0);
            if (firstLast.size() > 1) {
                // A station first seen in the last year has no earlier record to compare with:
                // its code may be FIPS or ISO, we cannot know. They are counted here, per code.
                Map<String, Integer> newStations = new TreeMap<>();
                for (Task2Enrich.StationReference r : references.values()) {
                    if (r.date().getYear() == lastYear) {
                        newStations.merge(r.code() == null ? Task2Enrich.NO_CODE : r.code(), 1, Integer::sum);
                    }
                }
                report.add("  stations first seen in " + lastYear + " (code not checkable against earlier years): "
                        + newStations.values().stream().mapToInt(Integer::intValue).sum() + " " + newStations);
            }
        }

        out.writeText("validation.txt", report);
    }

    /** count / min / max / mean of one nullable field, in one pass (StatCounter). */
    private static String range(String name, JavaRDD<WeatherDay> days, Function<WeatherDay, Double> field) {
        StatCounter s = days.map(field).filter(v -> v != null).mapToDouble(v -> v).stats();
        return String.format(Locale.ROOT, "  %-10s n=%d  min=%.2f  max=%.2f  mean=%.2f",
                name, s.count(), s.min(), s.max(), s.mean());
    }
}
