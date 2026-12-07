package org.example;

import java.io.Serializable;

/** RDD key (country, year), used by Task 3A and Task 3C. */
record CountryYear(String country, int year) implements Serializable {
}
