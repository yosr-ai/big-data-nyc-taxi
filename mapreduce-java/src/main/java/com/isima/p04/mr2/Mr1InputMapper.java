package com.isima.p04.mr2;

import com.isima.p04.common.P04Counters;
import com.isima.p04.common.TaggedCountWritable;
import com.isima.p04.common.ZoneDowHourWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;
import java.time.LocalDate;

/**
 * Mapper MR2 (entrée 1) : lit les agrégats horaires produits par MR1
 * (zone,date,hour,count,...) et les tague avec "MR1".
 */
public class Mr1InputMapper extends Mapper<LongWritable, Text, ZoneDowHourWritable, TaggedCountWritable> {

    private final ZoneDowHourWritable outKey = new ZoneDowHourWritable();
    private final TaggedCountWritable outVal = new TaggedCountWritable();

    @Override
    protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString().trim();
        if (line.isEmpty() || line.startsWith("zone")) {
            return;
        }

        String[] parts = line.split(",", -1);
        if (parts.length < 4) {
            return;
        }

        int zoneId = Integer.parseInt(parts[0].trim());
        String dateStr = parts[1].trim();
        int hour = Integer.parseInt(parts[2].trim());
        long count = Long.parseLong(parts[3].trim());

        LocalDate localDate = LocalDate.parse(dateStr);
        int dayOfWeek = localDate.getDayOfWeek().getValue(); // 1 (Lundi) .. 7 (Dimanche)

        outKey.set(zoneId, dayOfWeek, hour);
        outVal.set("MR1", dateStr, count);
        context.getCounter(P04Counters.MR1_RECORDS_READ).increment(1);
        context.write(outKey, outVal);
    }
}
