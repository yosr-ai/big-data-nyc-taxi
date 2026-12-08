package com.isima.p04.mr2;

import com.isima.p04.common.P04Counters;
import com.isima.p04.common.TaggedCountWritable;
import com.isima.p04.common.ZoneDowHourWritable;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Counter;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.MultipleInputs;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Driver Hadoop MapReduce MR2 : Calcul des profils historiques (zone, jour_semaine, heure).
 * Usage : hadoop jar p04-taxi-mapreduce.jar com.isima.p04.mr2.HistoricalProfileJob <mr1_output_dir> <calendar_csv> <output_dir>
 */
public class HistoricalProfileJob extends Configured implements Tool {

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 3) {
            System.err.println("Usage: HistoricalProfileJob <mr1_output_dir> <calendar_csv_path> <output_path>");
            return 2;
        }

        Configuration conf = getConf();
        conf.set("mapreduce.output.textoutputformat.separator", ",");

        Path mr1InputPath = new Path(args[0]);
        Path calendarPath = new Path(args[1]);
        Path outputPath = new Path(args[2]);

        FileSystem fs = outputPath.getFileSystem(conf);
        if (fs.exists(outputPath)) {
            throw new IllegalStateException("Le répertoire de sortie MR2 existe déjà : " + outputPath
                    + ". Utilisez un nouveau run_ID pour préserver la traçabilité.");
        }

        Job job = Job.getInstance(conf, "P04-MR2-HistoricalProfiles");
        job.setJarByClass(HistoricalProfileJob.class);

        MultipleInputs.addInputPath(job, mr1InputPath, TextInputFormat.class, Mr1InputMapper.class);
        MultipleInputs.addInputPath(job, calendarPath, TextInputFormat.class, CalendarInputMapper.class);

        job.setReducerClass(HistoricalProfileReducer.class);
        job.setMapOutputKeyClass(ZoneDowHourWritable.class);
        job.setMapOutputValueClass(TaggedCountWritable.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileOutputFormat.setOutputPath(job, outputPath);

        boolean success = job.waitForCompletion(true);
        if (success) {
            System.out.println("=== COMPTEURS AUDIT MR2 ===");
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
        int exitCode = ToolRunner.run(new Configuration(), new HistoricalProfileJob(), args);
        System.exit(exitCode);
    }
}
