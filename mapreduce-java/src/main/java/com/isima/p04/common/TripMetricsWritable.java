package com.isima.p04.common;

import org.apache.hadoop.io.Writable;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/**
 * Valeur intermédiaire MR1 : sommes associatives compatibles avec un Combiner.
 * Ne stocke jamais de moyenne non pondérée afin de préserver l'exactitude mathématique.
 */
public class TripMetricsWritable implements Writable {
    private long tripCount;
    private double sumDurationMinutes;
    private long validDurationCount;
    private double sumDistanceMiles;
    private long validDistanceCount;

    public TripMetricsWritable() {
    }

    public TripMetricsWritable(long tripCount, double sumDurationMinutes, long validDurationCount,
                               double sumDistanceMiles, long validDistanceCount) {
        this.tripCount = tripCount;
        this.sumDurationMinutes = sumDurationMinutes;
        this.validDurationCount = validDurationCount;
        this.sumDistanceMiles = sumDistanceMiles;
        this.validDistanceCount = validDistanceCount;
    }

    public void set(long tripCount, double sumDurationMinutes, long validDurationCount,
                    double sumDistanceMiles, long validDistanceCount) {
        this.tripCount = tripCount;
        this.sumDurationMinutes = sumDurationMinutes;
        this.validDurationCount = validDurationCount;
        this.sumDistanceMiles = sumDistanceMiles;
        this.validDistanceCount = validDistanceCount;
    }

    public void add(TripMetricsWritable other) {
        this.tripCount += other.tripCount;
        this.sumDurationMinutes += other.sumDurationMinutes;
        this.validDurationCount += other.validDurationCount;
        this.sumDistanceMiles += other.sumDistanceMiles;
        this.validDistanceCount += other.validDistanceCount;
    }

    public long getTripCount() {
        return tripCount;
    }

    public double getSumDurationMinutes() {
        return sumDurationMinutes;
    }

    public long getValidDurationCount() {
        return validDurationCount;
    }

    public double getSumDistanceMiles() {
        return sumDistanceMiles;
    }

    public long getValidDistanceCount() {
        return validDistanceCount;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeLong(tripCount);
        out.writeDouble(sumDurationMinutes);
        out.writeLong(validDurationCount);
        out.writeDouble(sumDistanceMiles);
        out.writeLong(validDistanceCount);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        this.tripCount = in.readLong();
        this.sumDurationMinutes = in.readDouble();
        this.validDurationCount = in.readLong();
        this.sumDistanceMiles = in.readDouble();
        this.validDistanceCount = in.readLong();
    }
}
