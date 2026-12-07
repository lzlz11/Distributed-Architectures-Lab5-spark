package org.example;

import scala.Tuple2;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

final class PrecipitationOutput {
    private static final String HEADER = "country_name,season,avg_daily_precip_mm,n_days";

    static void write(Path directory,
                      List<Tuple2<Tuple2<String, String>, Tuple2<Double, Long>>> seasonalTotals,
                      Optional<Tuple2<String, Tuple2<Double, Long>>> wettest, String warmestYear)
            throws IOException {
        List<String> rows = new ArrayList<>();
        for (Tuple2<Tuple2<String, String>, Tuple2<Double, Long>> entry : seasonalTotals) {
            Tuple2<String, String> key = entry._1();
            Tuple2<Double, Long> totals = entry._2();
            rows.add(String.format(Locale.ROOT, "%s,%s,%.4f,%d", csvField(key._1()), key._2(),
                    PrecipitationAnalysis.averageMm(totals), totals._2()));
        }
        rows.sort(String::compareTo);
        rows.add(0, HEADER);

        String wettestCountry = wettest.map(entry -> String.format(Locale.ROOT,
                "Wettest country: %s (%.4f mm per reported station-day, n_days=%d)",
                entry._1(), PrecipitationAnalysis.averageMm(entry._2()), entry._2()._2()))
                .orElse("Wettest country: no reported precipitation observations");

        Files.createDirectories(directory);
        Files.write(directory.resolve("precip_seasonal.csv"), rows, StandardCharsets.UTF_8);
        Files.write(directory.resolve("summary.txt"), Arrays.asList(warmestYear, wettestCountry),
                StandardCharsets.UTF_8);

        System.out.println("\nSeasonal precipitation by country");
        rows.stream().limit(11).forEach(System.out::println);
        System.out.println(wettestCountry);
        System.out.println("Results written to " + directory.toAbsolutePath().normalize());
    }

    private static String csvField(String value) {
        return value.contains(",") || value.contains("\"") || value.contains("\n") || value.contains("\r")
                ? "\"" + value.replace("\"", "\"\"") + "\"" : value;
    }
}
