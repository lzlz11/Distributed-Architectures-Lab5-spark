package org.example;

import au.com.bytecode.opencsv.CSVParser;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.util.LongAccumulator;

import java.io.IOException;
import java.io.Serializable;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Task 1 - Load and clean.
 *
 * <pre>
 *   textFile (one element per CSV line, one partition per station file)
 *     -> coalesce(48)         thousands of small partitions -> 48 partitions (narrow, no shuffle)
 *     -> map(parseLine)       one line -> one Observation, or null if the line is removed
 *     -> filter(not null)
 * </pre>
 * Everything here is narrow (no shuffle): Task 1 runs inside the first stage of the job.
 *
 * Rules:
 * - header lines and malformed lines are removed;
 * - missing values are handled per field (a missing PRCP keeps the temperature of that day);
 * - the missing code is filtered BEFORE converting (9999.9 F would otherwise become 5537 C);
 * - removed / invalid values are counted per reason with accumulators (no extra pass on the data).
 */
final class Task1LoadAndClean {

    // ---- GSOD CSV columns (28 columns, see doc/readme.txt of the dataset) ----
    private static final int N_COLUMNS = 28;
    private static final int STATION = 0;
    private static final int DATE = 1;
    private static final int LATITUDE = 2;
    private static final int NAME = 5;
    private static final int TEMP = 6;
    private static final int GUST = 19;
    private static final int MAX = 20;
    private static final int MIN = 22;
    private static final int PRCP = 24;
    private static final int PRCP_ATTRIBUTES = 25;
    private static final int FRSHTT = 27;

    // ---- missing-value code of each field ----
    private static final double MISSING_TEMP_F = 9999.9;
    private static final double MISSING_PRCP_INCH = 99.99;
    private static final double MISSING_WIND_KNOT = 999.9;
    private static final String PRCP_INCOMPLETE = "I";   // PRCP_ATTRIBUTES = I: incomplete, treated as missing

    // ---- unit conversions ----
    static final double MM_PER_INCH = 25.4;
    static final double KMH_PER_KNOT = 1.852;

    /**
     * Number of partitions after loading. GSOD has one small file (~75 KB) per station and per year:
     * 12 000 files for one year, 37 000 for three years, and textFile makes one partition per file.
     * Without coalesce every stage would have 37 000 tiny tasks, and every shuffle would also have
     * 37 000 reduce partitions (a shuffle keeps the number of partitions of its parent by default).
     * Each map task then writes one index entry per reduce partition: 37 000 x 37 000 x 8 bytes =
     * about 11 GB of shuffle index files PER SHUFFLE, and the time is spent scheduling tasks.
     * 48 = 4 x 12 cores: enough tasks to keep every core busy, few enough to stay cheap.
     */
    static final int DEFAULT_PARTITIONS = 48;

    // compiled once (String.matches would compile the pattern again for each of the 12 million lines)
    private static final Pattern TWO_LETTER_CODE = Pattern.compile("[A-Z]{2}");
    private static final Pattern SIX_FLAGS = Pattern.compile("[01]{6}");

    // ---- plausible range of a daily temperature in C; values outside are treated as invalid ----
    static final double MIN_PLAUSIBLE_TEMP_C = -90.0;
    static final double MAX_PLAUSIBLE_TEMP_C = 60.0;

    /**
     * One accumulator per removal / invalid reason.
     * Note: accumulators updated inside a transformation can over-count when a task is retried or
     * the RDD is recomputed. We read them right after the first action that fills the cache, so
     * every line has been counted exactly once at that moment.
     */
    static final class Counters implements Serializable {
        final LongAccumulator linesRead;
        final LongAccumulator headerLines;       // removed
        final LongAccumulator malformedLines;    // removed: not 28 columns / no station id
        final LongAccumulator badDate;           // removed: DATE cannot be parsed
        final LongAccumulator missingCountryCode;// kept, country unknown (listed in Task 2)
        final LongAccumulator missingLatitude;   // kept, no season
        final LongAccumulator missingTemp;       // kept, TEMP = null
        final LongAccumulator missingMax;        // kept, MAX = null
        final LongAccumulator missingMin;        // kept, MIN = null
        final LongAccumulator implausibleTemp;   // kept, the implausible TEMP/MAX/MIN value = null
        final LongAccumulator missingPrcp;       // kept, PRCP = null (99.99 or attribute I)
        final LongAccumulator missingGust;       // kept, GUST = null
        final LongAccumulator badFrshtt;         // kept, all 6 flags = false

        Counters(JavaSparkContext sc) {
            linesRead = sc.sc().longAccumulator("lines read");
            headerLines = sc.sc().longAccumulator("removed: header line");
            malformedLines = sc.sc().longAccumulator("removed: malformed line");
            badDate = sc.sc().longAccumulator("removed: invalid date");
            missingCountryCode = sc.sc().longAccumulator("missing country code");
            missingLatitude = sc.sc().longAccumulator("missing latitude");
            missingTemp = sc.sc().longAccumulator("missing TEMP");
            missingMax = sc.sc().longAccumulator("missing MAX");
            missingMin = sc.sc().longAccumulator("missing MIN");
            implausibleTemp = sc.sc().longAccumulator("implausible temperature");
            missingPrcp = sc.sc().longAccumulator("missing PRCP");
            missingGust = sc.sc().longAccumulator("missing GUST");
            badFrshtt = sc.sc().longAccumulator("invalid FRSHTT");
        }

        List<String> report(long keptRecords) {
            List<String> lines = new ArrayList<>();
            lines.add("lines_read," + linesRead.value());
            lines.add("removed_header_lines," + headerLines.value());
            lines.add("removed_malformed_lines," + malformedLines.value());
            lines.add("removed_invalid_date," + badDate.value());
            lines.add("records_kept," + keptRecords);
            lines.add("kept_missing_country_code," + missingCountryCode.value());
            lines.add("kept_missing_latitude," + missingLatitude.value());
            lines.add("field_missing_temp," + missingTemp.value());
            lines.add("field_missing_max," + missingMax.value());
            lines.add("field_missing_min," + missingMin.value());
            lines.add("field_implausible_temp_value," + implausibleTemp.value());
            lines.add("field_missing_prcp," + missingPrcp.value());
            lines.add("field_missing_gust," + missingGust.value());
            lines.add("field_invalid_frshtt," + badFrshtt.value());
            return lines;
        }
    }

    private Task1LoadAndClean() {
    }

    /**
     * Reads every CSV file matched by inputPath and returns the cleaned observations (lazy: nothing runs yet).
     *
     * @param partitions number of partitions after loading; 0 keeps one partition per file
     *                   (the "small files" case measured in the distributed study, E1)
     */
    static JavaRDD<Observation> loadAndClean(JavaSparkContext sc, String inputPath, Counters counters,
                                             int partitions) {
        JavaRDD<String> lines = sc.textFile(inputPath);      // one partition per small station file
        if (partitions > 0) {
            // coalesce is NARROW: each new partition simply reads several files one after the other.
            // No shuffle, no new stage: it only changes how many tasks the first stage has.
            lines = lines.coalesce(partitions);
        }
        return lines
                .map(line -> parseLine(line, counters))      // narrow
                .filter(Objects::nonNull);                   // narrow
    }

    /** Parses one CSV line. Returns null when the whole line must be removed. */
    static Observation parseLine(String line, Counters c) {
        c.linesRead.add(1);

        // 1. header line: every station file starts with one
        if (line.startsWith("\"STATION\"")) {
            c.headerLines.add(1);
            return null;
        }

        // 2. quote-aware split: NAME contains commas, e.g. "LISBOA GEOFISICA, PO"
        String[] f;
        try {
            f = new CSVParser().parseLine(line);
        } catch (IOException e) {
            c.malformedLines.add(1);
            return null;
        }
        if (f.length != N_COLUMNS || f[STATION].isBlank()) {
            c.malformedLines.add(1);
            return null;
        }

        // 3. date
        LocalDate date;
        try {
            date = LocalDate.parse(f[DATE].trim());
        } catch (DateTimeParseException e) {
            c.badDate.add(1);
            return null;
        }

        // 4. NAME = "STATION NAME, CC" (US stations: "NAME, ST US"): the FIPS code is the last word
        String name = f[NAME].trim();
        int lastSpace = name.lastIndexOf(' ');
        String fipsCode = lastSpace < 0 ? null : name.substring(lastSpace + 1);
        String stationName = name;
        if (fipsCode != null && TWO_LETTER_CODE.matcher(fipsCode).matches()) {
            stationName = name.substring(0, lastSpace).trim();
            if (stationName.endsWith(",")) {
                stationName = stationName.substring(0, stationName.length() - 1).trim();
            }
        } else {
            fipsCode = null;
            c.missingCountryCode.add(1);
        }

        // 5. each field: missing code first, then unit conversion.
        //    intern(): the ~365 records of a station share ONE String for its id, name and code
        //    instead of 365 copies, which makes the cached RDD much smaller.
        return new Observation(
                f[STATION].trim().intern(),
                stationName.intern(),
                fipsCode == null ? null : fipsCode.intern(),
                date,
                latitude(f[LATITUDE], c),
                celsius(f[TEMP], c.missingTemp, c),
                celsius(f[MAX], c.missingMax, c),
                celsius(f[MIN], c.missingMin, c),
                precipitationMm(f[PRCP], f[PRCP_ATTRIBUTES], c),
                gustKmh(f[GUST], c),
                frshtt(f[FRSHTT], c));
    }

    /** F -> C. 9999.9 is missing; a converted value outside [-90, 60] C is implausible. */
    private static Double celsius(String raw, LongAccumulator missing, Counters c) {
        Double fahrenheit = number(raw);
        if (fahrenheit == null || fahrenheit == MISSING_TEMP_F) {
            missing.add(1);
            return null;
        }
        double celsius = (fahrenheit - 32.0) * 5.0 / 9.0;
        if (celsius < MIN_PLAUSIBLE_TEMP_C || celsius > MAX_PLAUSIBLE_TEMP_C) {
            c.implausibleTemp.add(1);
            return null;
        }
        return celsius;
    }

    /** inches -> mm. 99.99 is missing, and PRCP_ATTRIBUTES = I (incomplete) is treated as missing. */
    private static Double precipitationMm(String raw, String attribute, Counters c) {
        Double inches = number(raw);
        if (inches == null || inches < 0 || inches == MISSING_PRCP_INCH
                || PRCP_INCOMPLETE.equals(attribute.trim())) {
            c.missingPrcp.add(1);
            return null;
        }
        return inches * MM_PER_INCH;
    }

    /** knots -> km/h. 999.9 is missing. */
    private static Double gustKmh(String raw, Counters c) {
        Double knots = number(raw);
        if (knots == null || knots == MISSING_WIND_KNOT || knots < 0) {
            c.missingGust.add(1);
            return null;
        }
        return knots * KMH_PER_KNOT;
    }

    private static Double latitude(String raw, Counters c) {
        Double latitude = number(raw);
        if (latitude == null || latitude < -90 || latitude > 90) {
            c.missingLatitude.add(1);
            return null;
        }
        return latitude;
    }

    /** FRSHTT stays a string: as an integer "001000" would lose its leading zeros. */
    private static String frshtt(String raw, Counters c) {
        String value = raw.trim();
        if (!SIX_FLAGS.matcher(value).matches()) {
            c.badFrshtt.add(1);
            return null;
        }
        return value.intern();   // only 64 possible values
    }

    private static Double number(String raw) {
        try {
            double value = Double.parseDouble(raw.trim());
            return Double.isFinite(value) ? value : null;
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
