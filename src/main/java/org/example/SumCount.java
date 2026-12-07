package org.example;

import java.io.Serializable;

/**
 * (sum, count) pair used for every average: averages are computed as total sum / total count,
 * never as an average of averages. Adding two SumCounts is associative, so reduceByKey can
 * combine them on the map side before the shuffle.
 */
record SumCount(double sum, long count) implements Serializable {

    static SumCount of(double value) {
        return new SumCount(value, 1L);
    }

    SumCount plus(SumCount other) {
        return new SumCount(sum + other.sum, count + other.count);
    }

    double mean() {
        return sum / count;
    }
}
