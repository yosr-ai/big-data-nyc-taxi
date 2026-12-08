package com.isima.p04.mr1;

import com.isima.p04.common.TripMetricsWritable;
import com.isima.p04.common.ZoneDateHourWritable;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

/**
 * Combiner MR1 : additionne uniquement des grandeurs associatives (comptes et sommes).
 * Aucune moyenne n'est calculée ici pour garantir l'exactitude mathématique.
 */
public class HourlyDemandCombiner extends Reducer<ZoneDateHourWritable, TripMetricsWritable, ZoneDateHourWritable, TripMetricsWritable> {

    private final TripMetricsWritable aggregated = new TripMetricsWritable();

    @Override
    protected void reduce(ZoneDateHourWritable key, Iterable<TripMetricsWritable> values, Context context)
            throws IOException, InterruptedException {
        aggregated.set(0L, 0.0, 0L, 0.0, 0L);
        for (TripMetricsWritable val : values) {
            aggregated.add(val);
        }
        context.write(key, aggregated);
    }
}
