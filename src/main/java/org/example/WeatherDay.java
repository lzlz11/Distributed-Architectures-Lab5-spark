package org.example;

import java.io.Serializable;
import java.time.LocalDate;

/**
 * Output of Task 2: an Observation enriched with country name, year, month, season and FRSHTT flags.
 * This is the RDD element that is cached and reused by every analysis of Task 3.
 */
record WeatherDay(
        String stationId,
        String stationName,
        String countryCode,
        String countryName,   // null when the FIPS code is not in country-list.txt
        LocalDate date,
        int year,
        int month,
        String season,        // winter/spring/summer/autumn, swapped south of the equator; null without latitude
        Double latitude,
        Double tempC,
        Double maxTempC,
        Double minTempC,
        Double precipMm,
        Double gustKmh,
        boolean fog,
        boolean rain,
        boolean snowIce,
        boolean hail,
        boolean thunder,
        boolean tornado
) implements Serializable {

    Station station() {
        return new Station(stationId, stationName, countryName);
    }
}
