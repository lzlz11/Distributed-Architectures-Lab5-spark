package org.example;

import java.io.Serializable;
import java.time.LocalDate;

/**
 * Output of Task 2: an Observation enriched with country name, year, month, season and FRSHTT flags.
 * This is the RDD element used by every analysis of Task 3.
 */
record WeatherDay(
        String stationId,
        String stationName,     // reference name of the station (same in every year)
        String rawCountryCode,  // code written in the NAME of THIS record (may be ISO in 2024)
        String countryCode,     // reference code of the station (FIPS), used for the country name
        String countryName,     // null when the code is not in country-list.txt
        LocalDate date,
        int year,
        int month,
        String season,          // winter/spring/summer/autumn, swapped south of the equator; null without latitude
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
