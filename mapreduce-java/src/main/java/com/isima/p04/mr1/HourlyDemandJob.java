package com.isima.p04.mr1;

import com.isima.p04.common.P04Counters;
import com.isima.p04.common.TripMetricsWritable;
import com.isima.p04.common.ZoneDateHourWritable;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Counter;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Driver Hadoop MapReduce MR1 : Agrégation horaire de la demande observée.
 * Usage : hadoop jar p04-taxi-mapreduce.jar com.isima.p04.mr1.HourlyDemandJob <input_dir> <output_dir>
 */
public class HourlyDemandJob extends Configured implements Tool {

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: HourlyDemandJob <input_path> <output_path>");
            return 2;
        }

        Configuration conf = getConf();
        // Séparateur virgule pour générer un CSV propre en sortie
        conf.set("mapreduce.output.textoutputformat.separator", ",");

        Path inputPath = new Path(args[0]);
        Path outputPath = new Path(args[1]);

        // Exigence 8.3 : ne jamais écraser silencieusement un répertoire de sortie existant
        FileSystem fs = outputPath.getFileSystem(conf);
        if (fs.exists(outputPath)) {
            throw new IllegalStateException("Le répertoire de sortie MR1 existe déjà : " + outputPath
                    + ". Utilisez un nouveau run_ID pour préserver la traçabilité des exécutions.");
        }

        Job job = Job.getInstance(conf, "P04-MR1-HourlyDemandAggregation");
        job.setJarByClass(HourlyDemandJob.class);

        job.setMapperClass(HourlyDemandMapper.class);
        job.setCombinerClass(HourlyDemandCombiner.class);
        job.setReducerClass(HourlyDemandReducer.class);

        job.setMapOutputKeyClass(ZoneDateHourWritable.class);
        job.setMapOutputValueClass(TripMetricsWritable.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, inputPath);
        FileOutputFormat.setOutputPath(job, outputPath);

        boolean success = job.waitForCompletion(true);
        if (success) {
            System.out.println("=== COMPTEURS AUDIT MR1 ===");
            for (P04Counters c : P04Counters.values()) {
                Counter counter = job.getCounters().findCounter(c);
                if (counter != null && counter.getValue() > 0) {
                    System.out.println(c.name() + " = " + counter.getValue());
                }
            }
        }
        return success ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        int exitCode = ToolRunner.run(new Configuration(), new HourlyDemandJob(), args);
        System.exit(exitCode);
    }
}
