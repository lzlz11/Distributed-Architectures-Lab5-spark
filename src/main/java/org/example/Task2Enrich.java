package org.example;

import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.broadcast.Broadcast;
import scala.Tuple2;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Task 2 - Enrich.
 *
 * <pre>
 *   Observation -> map(toWeatherDay) -> WeatherDay
 *     + country name    (FIPS code -> name, lookup in a broadcast map: no shuffle, no join)
 *     + year, month, meteorological season (swapped for negative latitude)
 *     + FRSHTT decoded into 6 flags
 * </pre>
 * Still narrow: Task 1 and Task 2 run together in the first stage of each job.
 */
final class Task2Enrich {

    // month 12,1,2 -> 0 ; 3,4,5 -> 1 ; 6,7,8 -> 2 ; 9,10,11 -> 3   (Northern hemisphere)
    private static final String[] SEASONS = {"winter", "spring", "summer", "autumn"};
    static final String NO_CODE = "(no code)";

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

    /** Broadcast version of the lookup: the map is shipped once per executor, records are not moved. */
    static JavaRDD<WeatherDay> enrich(JavaRDD<Observation> observations,
                                      Broadcast<Map<String, String>> countries) {
        return observations.map(o -> toWeatherDay(o,
                o.fipsCode() == null ? null : countries.value().get(o.fipsCode())));   // narrow
    }

    /** Builds the enriched record; countryName is null when the code is unmapped. */
    static WeatherDay toWeatherDay(Observation o, String countryName) {
        String flags = o.frshtt() == null ? "000000" : o.frshtt();
        return new WeatherDay(
                o.stationId(), o.stationName(), o.fipsCode(), countryName,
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
}
