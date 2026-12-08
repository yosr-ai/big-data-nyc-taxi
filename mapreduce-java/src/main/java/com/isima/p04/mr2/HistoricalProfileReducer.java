package com.isima.p04.mr2;

import com.isima.p04.common.P04Counters;
import com.isima.p04.common.TaggedCountWritable;
import com.isima.p04.common.ZoneDowHourWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Reducer MR2 : joint par date le calendrier de couverture ("CAL") et les comptages MR1 ("MR1").
 * Convention statistique documentée : écart-type de population (division par n_days) :
 * std = sqrt( (1 / n_days) * sum((x_i - mean)^2) ).
 * Sortie : zone,day_of_week,hour,n_days,mean_count,std_count,status
 */
public class HistoricalProfileReducer extends Reducer<ZoneDowHourWritable, TaggedCountWritable, Text, Text> {

    private final Text outKey = new Text();
    private final Text outVal = new Text();
    private int minDays;

    @Override
    protected void setup(Context context) {
        minDays = context.getConfiguration().getInt("p04.min.days", 3);
    }

    @Override
    protected void reduce(ZoneDowHourWritable key, Iterable<TaggedCountWritable> values, Context context)
            throws IOException, InterruptedException {

        Set<String> calendarDates = new HashSet<>();
        Map<String, Long> mr1CountsByDate = new HashMap<>();

        for (TaggedCountWritable val : values) {
            if ("CAL".equals(val.getSourceTag())) {
                calendarDates.add(val.getDate());
            } else if ("MR1".equals(val.getSourceTag())) {
                mr1CountsByDate.merge(val.getDate(), val.getCount(), Long::sum);
            }
        }

        // Tracer les observations MR1 éventuelles hors calendrier explicite (journée incomplète exclue)
        for (String mr1Date : mr1CountsByDate.keySet()) {
            if (!calendarDates.contains(mr1Date)) {
                context.getCounter(P04Counters.MR1_DATE_NOT_IN_CALENDAR).increment(1);
            }
        }

        if (calendarDates.isEmpty()) {
            return;
        }

        List<Long> series = new ArrayList<>(calendarDates.size());
        double sum = 0.0;
        for (String calDate : calendarDates) {
            Long observed = mr1CountsByDate.get(calDate);
            long count;
            if (observed != null) {
                count = observed;
            } else {
                count = 0L;
                context.getCounter(P04Counters.MR2_ZERO_SLOTS_FILLED).increment(1);
            }
            series.add(count);
            sum += count;
        }

        int nDays = series.size();
        double mean = sum / nDays;

        double sqDiffSum = 0.0;
        for (long c : series) {
            double diff = c - mean;
            sqDiffSum += diff * diff;
        }
        // Écart-type de population (diviseur n_days)
        double std = Math.sqrt(sqDiffSum / nDays);

        String status;
        if (nDays < minDays) {
            status = "INSUFFICIENT_HISTORY";
            context.getCounter(P04Counters.MR2_INSUFFICIENT_HISTORY_GROUPS).increment(1);
        } else {
            status = "OK";
        }

        outKey.set(key.toString());
        outVal.set(String.format(Locale.US, "%d,%.4f,%.4f,%s", nDays, mean, std, status));

        context.getCounter(P04Counters.MR2_OUTPUT_PROFILES).increment(1);
        context.write(outKey, outVal);
    }
}
