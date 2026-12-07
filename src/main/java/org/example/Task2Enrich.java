package org.example;

import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.broadcast.Broadcast;
import scala.Tuple2;

import java.io.IOException;
import java.io.Serializable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.example.Task4SaveResults.csv;

/**
 * Task 2 - Enrich.
 *
 * <pre>
 *   Observation -> map(toWeatherDay) -> WeatherDay
 *     + country name    (FIPS code -> name, lookup in a broadcast map: no shuffle, no join)
 *     + year, month, meteorological season (swapped for negative latitude)
 *     + FRSHTT decoded into 6 flags
 * </pre>
 * The enrichment itself is narrow: it runs inside the first stage of each job.
 *
 * <b>Which country code?</b> NAME "normally" ends with a FIPS code, but in the 2024 files NOAA
 * renamed about 250 stations with ISO codes. The same two letters then mean another country in
 * country-list.txt (which is FIPS):
 * <pre>
 *   CONCORDIA  2022-2023 "AY" = ANTARCTICA    2024 "AQ" = AMERICAN SAMOA in FIPS
 *   139 Swiss stations   "SZ" = SWITZERLAND   2024 "CH" = CHINA in FIPS
 * </pre>
 * A translation table ISO -> FIPS cannot repair this: in 2024 "CH" is written both on Chinese
 * stations (FIPS) and on Swiss stations (ISO). So we use the station's own history: the reference
 * code of a station is the code of its EARLIEST record ({@link #stationReferences}), and every
 * record of the station gets the country of that reference code. The code written in the record is
 * kept in rawCountryCode, and the differences are listed in country_code_changes.csv.
 * The raw CSV files are never modified: all of this happens in the RDD, at run time.
 */
final class Task2Enrich {

    // month 12,1,2 -> 0 ; 3,4,5 -> 1 ; 6,7,8 -> 2 ; 9,10,11 -> 3   (Northern hemisphere)
    private static final String[] SEASONS = {"winter", "spring", "summer", "autumn"};
    static final String NO_CODE = "(no code)";
    static final String UNMAPPED = "(unmapped)";

    /** Name and country code of a station in its earliest record that has a code. */
    record StationReference(LocalDate date, String code, String name) implements Serializable {

        /** Keeps the better reference of two: a record with a code first, then the earliest date. */
        StationReference orEarlier(StationReference other) {
            if ((code == null) != (other.code == null)) {
                return code != null ? this : other;
            }
            int byDate = date.compareTo(other.date);
            if (byDate != 0) {
                return byDate < 0 ? this : other;
            }
            return name.compareTo(other.name) <= 0 ? this : other;   // same day: any fixed rule
        }
    }

    /** RDD key of country_code_changes.csv: a station and a code that differs from its reference code. */
    record CodeChange(String stationId, String stationName, String referenceCode, String otherCode)
            implements Serializable {
    }

    private Task2Enrich() {
    }

    /** Reads country-list.txt on the driver: "FIPS  COUNTRY NAME" (FIPS, not ISO: GM = Germany). */
    static Map<String, String> loadCountryList(Path path) throws IOException {
        Map<String, String> countries = new HashMap<>();
        for (String line : Files.readAllLines(path)) {
            String[] parts = line.trim().split("\\s+", 2);
            if (parts.length == 2 && parts[0].matches("[A-Z]{2}")) {
                countries.put(parts[0], parts[1].trim());
            }
        }
        return countries;
    }

    // ---------------------------------------------------------------- reference code of each station

    /**
     * station id -> its reference (earliest record with a code). About 12 000 entries: small enough
     * to be collected on the driver and sent back to the executors as a broadcast variable.
     */
    static Map<String, StationReference> stationReferences(JavaRDD<Observation> observations) {
        return new HashMap<>(observations
                .mapToPair(o -> new Tuple2<>(o.stationId(),
                        new StationReference(o.date(), o.fipsCode(), o.stationName())))
                .reduceByKey(StationReference::orEarlier)   // SHUFFLE -> new stage: all records of one station meet
                .collectAsMap());
    }

    // ---------------------------------------------------------------- enrichment

    /**
     * Country of the station's reference code (default).
     * Broadcast lookups: both maps are shipped once to each executor, the records are not moved.
     */
    static JavaRDD<WeatherDay> enrich(JavaRDD<Observation> observations,
                                      Broadcast<Map<String, String>> countries,
                                      Broadcast<Map<String, StationReference>> references) {
        return observations.map(o -> {                                   // narrow
            StationReference reference = references.value().get(o.stationId());
            String code = reference.code();
            return toWeatherDay(o, reference.name(), code, code == null ? null : countries.value().get(code));
        });
    }

    /** Country of the code written in each record, without the station reference (option --raw-codes). */
    static JavaRDD<WeatherDay> enrichWithRecordCodes(JavaRDD<Observation> observations,
                                                     Broadcast<Map<String, String>> countries) {
        return observations.map(o -> toWeatherDay(o, o.stationName(), o.fipsCode(),      // narrow
                o.fipsCode() == null ? null : countries.value().get(o.fipsCode())));
    }

    /** Builds the enriched record; countryName is null when the code is unmapped. */
    static WeatherDay toWeatherDay(Observation o, String stationName, String countryCode, String countryName) {
        String flags = o.frshtt() == null ? "000000" : o.frshtt();
        return new WeatherDay(
                o.stationId(), stationName, o.fipsCode(), countryCode, countryName,
                o.date(), o.date().getYear(), o.date().getMonthValue(),
                seasonOf(o.date().getMonthValue(), o.latitude()),
                o.latitude(),
                o.tempC(), o.maxTempC(), o.minTempC(), o.precipMm(), o.gustKmh(),
                flags.charAt(0) == '1',   // F fog
                flags.charAt(1) == '1',   // R rain or drizzle
                flags.charAt(2) == '1',   // S snow or ice pellets
                flags.charAt(3) == '1',   // H hail
                flags.charAt(4) == '1',   // T thunder
                flags.charAt(5) == '1');  // T tornado or funnel cloud
    }

    /** Meteorological season; swapped south of the equator; null without a valid latitude. */
    static String seasonOf(int month, Double latitude) {
        if (latitude == null) {
            return null;
        }
        int northern = (month % 12) / 3;
        return SEASONS[latitude < 0 ? (northern + 2) % 4 : northern];
    }

    // ---------------------------------------------------------------- reports of Task 2

    /** Codes that are not in country-list.txt, with their number of records (most frequent first). */
    static List<Tuple2<String, Long>> unmappedCodes(JavaRDD<WeatherDay> allDays) {
        List<Tuple2<String, Long>> codes = new ArrayList<>(allDays
                .filter(d -> d.countryName() == null)
                .mapToPair(d -> new Tuple2<>(d.countryCode() == null ? NO_CODE : d.countryCode(), 1L))
                .reduceByKey(Long::sum)   // SHUFFLE -> new stage: all records of one code meet in one task
                .collect());
        codes.sort(Comparator.comparing((Tuple2<String, Long> t) -> -t._2()).thenComparing(Tuple2::_1));
        return codes;
    }

    /**
     * Rows of country_code_changes.csv: the stations that have records whose code differs from the
     * reference code, with the country each code gives in country-list.txt.
     */
    static List<String> codeChanges(JavaRDD<WeatherDay> allDays, Map<String, String> countries) {
        List<Tuple2<CodeChange, Tuple2<Long, LocalDate>>> changes = new ArrayList<>(allDays
                .filter(d -> d.rawCountryCode() != null && !d.rawCountryCode().equals(d.countryCode()))
                .mapToPair(d -> new Tuple2<>(
                        new CodeChange(d.stationId(), d.stationName(), d.countryCode(), d.rawCountryCode()),
                        new Tuple2<>(1L, d.date())))
                .reduceByKey((a, b) -> new Tuple2<>(   // SHUFFLE -> new stage: one line per station and code
                        a._1() + b._1(), a._2().isBefore(b._2()) ? a._2() : b._2()))
                .collect());
        changes.sort(Comparator
                .comparing((Tuple2<CodeChange, Tuple2<Long, LocalDate>> e) -> e._1().referenceCode())
                .thenComparing(e -> e._1().otherCode())
                .thenComparing(e -> e._1().stationId()));

        List<String> rows = new ArrayList<>();
        for (Tuple2<CodeChange, Tuple2<Long, LocalDate>> e : changes) {
            CodeChange c = e._1();
            rows.add(csv(c.stationId(), c.stationName(),
                    c.referenceCode(), countries.getOrDefault(c.referenceCode(), UNMAPPED),
                    c.otherCode(), countries.getOrDefault(c.otherCode(), UNMAPPED),
                    e._2()._2(), e._2()._1()));
        }
        return rows;
    }
}
