package com.isima.p04.common;

import org.apache.hadoop.io.WritableComparable;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Objects;

/**
 * Clé composite MR2 : (zoneId, dayOfWeek [1=Lundi..7=Dimanche], hour [0..23]).
 */
public class ZoneDowHourWritable implements WritableComparable<ZoneDowHourWritable> {
    private int zoneId;
    private int dayOfWeek;
    private int hour;

    public ZoneDowHourWritable() {
    }

    public ZoneDowHourWritable(int zoneId, int dayOfWeek, int hour) {
        this.zoneId = zoneId;
        this.dayOfWeek = dayOfWeek;
        this.hour = hour;
    }

    public void set(int zoneId, int dayOfWeek, int hour) {
        this.zoneId = zoneId;
        this.dayOfWeek = dayOfWeek;
        this.hour = hour;
    }

    public int getZoneId() {
        return zoneId;
    }

    public int getDayOfWeek() {
        return dayOfWeek;
    }

    public int getHour() {
        return hour;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeInt(zoneId);
        out.writeInt(dayOfWeek);
        out.writeInt(hour);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        this.zoneId = in.readInt();
        this.dayOfWeek = in.readInt();
        this.hour = in.readInt();
    }

    @Override
    public int compareTo(ZoneDowHourWritable o) {
        int cmp = Integer.compare(this.zoneId, o.zoneId);
        if (cmp != 0) return cmp;
        cmp = Integer.compare(this.dayOfWeek, o.dayOfWeek);
        if (cmp != 0) return cmp;
        return Integer.compare(this.hour, o.hour);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof ZoneDowHourWritable)) return false;
        ZoneDowHourWritable that = (ZoneDowHourWritable) o;
        return zoneId == that.zoneId && dayOfWeek == that.dayOfWeek && hour == that.hour;
    }

    @Override
    public int hashCode() {
        return Objects.hash(zoneId, dayOfWeek, hour);
    }

    @Override
    public String toString() {
        return zoneId + "," + dayOfWeek + "," + String.format("%02d", hour);
    }
}
