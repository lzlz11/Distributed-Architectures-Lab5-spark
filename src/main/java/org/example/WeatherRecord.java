package org.example;

import java.io.Serializable;
import java.time.LocalDate;

final class WeatherRecord implements Serializable {
    private static final long serialVersionUID = 1L;

    final String stationId;
    final String stationName;
    final String countryName;
    final LocalDate date;
    final Double avgTempC;
    final Double maxTempC;
    final Double latitude;
    final Double precipMm;

    WeatherRecord(String stationId, String stationName, String countryName,
                  LocalDate date, Double avgTempC, Double maxTempC,
                  Double latitude, Double precipMm) {
        this.stationId = stationId;
        this.stationName = stationName;
        this.countryName = countryName;
        this.date = date;
        this.avgTempC = avgTempC;
        this.maxTempC = maxTempC;
        this.latitude = latitude;
        this.precipMm = precipMm;
    }
}
