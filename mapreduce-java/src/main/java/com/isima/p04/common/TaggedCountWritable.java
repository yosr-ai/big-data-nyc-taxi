package com.isima.p04.common;

import org.apache.hadoop.io.Writable;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/**
 * Valeur taguée pour MR2 : distingue les enregistrements issus de MR1 ("MR1")
 * des créneaux du calendrier de couverture ("CAL").
 */
public class TaggedCountWritable implements Writable {
    private String sourceTag; // "MR1" ou "CAL"
    private String date;      // YYYY-MM-DD
    private long count;

    public TaggedCountWritable() {
        this.sourceTag = "";
        this.date = "";
    }

    public TaggedCountWritable(String sourceTag, String date, long count) {
        this.sourceTag = sourceTag;
        this.date = date;
        this.count = count;
    }

    public void set(String sourceTag, String date, long count) {
        this.sourceTag = sourceTag;
        this.date = date;
        this.count = count;
    }

    public String getSourceTag() {
        return sourceTag;
    }

    public String getDate() {
        return date;
    }

    public long getCount() {
        return count;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeUTF(sourceTag);
        out.writeUTF(date);
        out.writeLong(count);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        this.sourceTag = in.readUTF();
        this.date = in.readUTF();
        this.count = in.readLong();
    }
}
