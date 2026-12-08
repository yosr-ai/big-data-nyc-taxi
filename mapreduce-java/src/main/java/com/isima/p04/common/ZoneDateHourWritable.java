package com.isima.p04.common;

import org.apache.hadoop.io.WritableComparable;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Objects;

/**
 * Clé composite MR1 : (PULocationID, YYYY-MM-DD, HH).
 */
public class ZoneDateHourWritable implements WritableComparable<ZoneDateHourWritable> {
    private int zoneId;
    private String date;
    private int hour;

    public ZoneDateHourWritable() {
        this.date = "";
    }

    public ZoneDateHourWritable(int zoneId, String date, int hour) {
        this.zoneId = zoneId;
        this.date = date;
        this.hour = hour;
    }

    public void set(int zoneId, String date, int hour) {
        this.zoneId = zoneId;
        this.date = date;
        this.hour = hour;
    }

    public int getZoneId() {
        return zoneId;
    }

    public String getDate() {
        return date;
    }

    public int getHour() {
        return hour;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeInt(zoneId);
        out.writeUTF(date);
        out.writeInt(hour);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        this.zoneId = in.readInt();
        this.date = in.readUTF();
        this.hour = in.readInt();
    }

    @Override
    public int compareTo(ZoneDateHourWritable o) {
        int cmp = Integer.compare(this.zoneId, o.zoneId);
        if (cmp != 0) return cmp;
        cmp = this.date.compareTo(o.date);
        if (cmp != 0) return cmp;
        return Integer.compare(this.hour, o.hour);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof ZoneDateHourWritable)) return false;
        ZoneDateHourWritable that = (ZoneDateHourWritable) o;
        return zoneId == that.zoneId && hour == that.hour && Objects.equals(date, that.date);
    }

    @Override
    public int hashCode() {
        return Objects.hash(zoneId, date, hour);
    }

    @Override
    public String toString() {
        return zoneId + "," + date + "," + String.format("%02d", hour);
    }
}
