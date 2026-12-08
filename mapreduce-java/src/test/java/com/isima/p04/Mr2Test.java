package com.isima.p04;

import com.isima.p04.mr2.HistoricalProfileJob;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests unitaires et d'intégration locale Hadoop (LocalJobRunner) pour MR2 :
 * - T03 : comptages 2, 0, 4 sur trois mercredis valides -> n_days=3, mean_count=2.0000
 * - T04 : journée manquante absente du calendrier -> NON convertie en zéro automatiquement
 */
public class Mr2Test {

    @Test
    void testT03AndT04ZeroHandlingAndMissingDayExclusion(@TempDir java.nio.file.Path tempDir) throws Exception {
        java.nio.file.Path mr1OutDir = tempDir.resolve("mr1_out");
        Files.createDirectories(mr1OutDir);
        java.nio.file.Path mr1File = mr1OutDir.resolve("part-r-00000");
        java.nio.file.Path calFile = tempDir.resolve("calendar_slots.csv");
        java.nio.file.Path mr2OutDir = tempDir.resolve("mr2_out");

        // Trois mercredis couverts (2025-01-08, 2025-01-15, 2025-01-22) :
        // - 2025-01-08 : 2 courses
        // - 2025-01-15 : 0 course (absent de MR1, mais présent dans le calendrier)
        // - 2025-01-22 : 4 courses
        // Note : 2025-01-29 (4e mercredi) est un jour manquant/incomplet -> absent du calendrier (T04) !
        Files.writeString(mr1File, String.join("\n",
                "161,2025-01-08,08,2,20.000,3.000,10.000,1.500",
                "161,2025-01-22,08,4,40.000,6.000,10.000,1.500"
        ));

        Files.writeString(calFile, String.join("\n",
                "zone_id,date,day_of_week,hour",
                "161,2025-01-08,3,8",
                "161,2025-01-15,3,8",
                "161,2025-01-22,3,8"
        ));

        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", "file:///");
        conf.set("mapreduce.framework.name", "local");
        conf.setInt("p04.min.days", 3);

        HistoricalProfileJob jobRunner = new HistoricalProfileJob();
        jobRunner.setConf(conf);
        int code = jobRunner.run(new String[]{
                mr1OutDir.toString(),
                calFile.toString(),
                mr2OutDir.toString()
        });
        assertEquals(0, code);

        List<String> lines = Files.readAllLines(mr2OutDir.resolve("part-r-00000"))
                .stream().filter(l -> !l.isBlank()).collect(Collectors.toList());
        assertEquals(1, lines.size());

        // mean = (2 + 0 + 4) / 3 = 2.0000 ; std_pop = sqrt(((0)^2 + (-2)^2 + (+2)^2) / 3) = sqrt(8/3) = 1.6330
        assertEquals("161,3,08,3,2.0000,1.6330,OK", lines.get(0));
    }
}
