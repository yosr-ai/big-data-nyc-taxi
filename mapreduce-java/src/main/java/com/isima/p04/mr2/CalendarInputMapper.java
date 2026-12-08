package com.isima.p04.mr2;

import com.isima.p04.common.P04Counters;
import com.isima.p04.common.TaggedCountWritable;
import com.isima.p04.common.ZoneDowHourWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

/**
 * Mapper MR2 (entrée 2) : lit le calendrier explicite de couverture
 * (zone_id,date,day_of_week,hour) afin d'inclure les créneaux valides à zéro course
 * sans confondre un zéro réel avec une journée manquante (T03, T04).
 */
public class CalendarInputMapper extends Mapper<LongWritable, Text, ZoneDowHourWritable, TaggedCountWritable> {

    private final ZoneDowHourWritable outKey = new ZoneDowHourWritable();
    private final TaggedCountWritable outVal = new TaggedCountWritable();

    @Override
    protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString().trim();
        if (line.isEmpty() || line.startsWith("zone_id")) {
            return;
        }

        String[] parts = line.split(",", -1);
        if (parts.length < 4) {
            return;
        }

        int zoneId = Integer.parseInt(parts[0].trim());
        String dateStr = parts[1].trim();
        int dayOfWeek = Integer.parseInt(parts[2].trim());
        int hour = Integer.parseInt(parts[3].trim());

        outKey.set(zoneId, dayOfWeek, hour);
        outVal.set("CAL", dateStr, 0L);
        context.getCounter(P04Counters.CALENDAR_SLOTS_READ).increment(1);
        context.write(outKey, outVal);
    }
}
