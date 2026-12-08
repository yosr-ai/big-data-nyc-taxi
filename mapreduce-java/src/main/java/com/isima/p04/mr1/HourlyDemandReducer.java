package com.isima.p04.mr1;

import com.isima.p04.common.P04Counters;
import com.isima.p04.common.TripMetricsWritable;
import com.isima.p04.common.ZoneDateHourWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;
import java.util.Locale;

/**
 * Reducer MR1 : produit une ligne unique par (zone, date, heure) :
 * zone,date,hour,count,sum_duration,sum_distance,avg_duration,avg_distance
 */
public class HourlyDemandReducer extends Reducer<ZoneDateHourWritable, TripMetricsWritable, Text, Text> {

    private final Text outKey = new Text();
    private final Text outVal = new Text();

    @Override
    protected void reduce(ZoneDateHourWritable key, Iterable<TripMetricsWritable> values, Context context)
            throws IOException, InterruptedException {
        TripMetricsWritable total = new TripMetricsWritable();
        for (TripMetricsWritable val : values) {
            total.add(val);
        }

        double avgDuration = total.getValidDurationCount() > 0
                ? total.getSumDurationMinutes() / total.getValidDurationCount()
                : 0.0;
        double avgDistance = total.getValidDistanceCount() > 0
                ? total.getSumDistanceMiles() / total.getValidDistanceCount()
                : 0.0;

        outKey.set(key.toString());
        outVal.set(String.format(Locale.US, "%d,%.3f,%.3f,%.3f,%.3f",
                total.getTripCount(),
                total.getSumDurationMinutes(),
                total.getSumDistanceMiles(),
                avgDuration,
                avgDistance));

        context.getCounter(P04Counters.MR1_OUTPUT_GROUPS).increment(1);
        context.write(outKey, outVal);
    }
}
