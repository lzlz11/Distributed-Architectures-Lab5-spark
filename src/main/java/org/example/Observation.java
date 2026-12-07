package org.example;

import java.io.Serializable;
import java.time.LocalDate;

/**
 * Output of Task 1: one cleaned GSOD line (one station on one date), already in metric units.
 * A field is null when GSOD reported it as missing; the other fields of the day stay usable.
 */
record Observation(
        String stationId,
        String stationName,   // NAME without the trailing country code
        String fipsCode,      // last word of NAME (e.g. "PO", "US"), null if absent
        LocalDate date,
        Double latitude,
        Double tempC,         // TEMP  (mean)  F -> C
        Double maxTempC,      // MAX           F -> C
        Double minTempC,      // MIN           F -> C
        Double precipMm,      // PRCP          inches -> mm
        Double gustKmh,       // GUST          knots -> km/h
        String frshtt         // 6-character 0/1 string, kept as a string (leading zeros matter)
) implements Serializable {
}
