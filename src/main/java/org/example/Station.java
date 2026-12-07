package org.example;

import java.io.Serializable;

/** A station with its display names; used as (part of) an RDD key so results always show names. */
record Station(String id, String name, String country) implements Serializable {
}
