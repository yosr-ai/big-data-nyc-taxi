package com.isima.p04;

import com.isima.p04.mr1.HourlyDemandJob;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests unitaires et d'intégration locale Hadoop (LocalJobRunner) pour MR1 :
 * - T01 : 3 courses même zone/date/heure -> compte=3, sommes exactes
 * - T02 : dates illisibles, PULocationID absent, durées négatives / distances manquantes
 * - T05 : test anti-fuite temporelle (rejet si mars 2025 présent dans l'historique)
 */
public class Mr1Test {

    @Test
    void testT01AndT02ExactAggregationAndQualityCounters(@TempDir java.nio.file.Path tempDir) throws Exception {
        java.nio.file.Path inputFile = tempDir.resolve("train_t01_t02.csv");
        java.nio.file.Path outputDir = tempDir.resolve("mr1_out");

        String csv = String.join("\n",
                "pickup_datetime,dropoff_datetime,PULocationID,DOLocationID,trip_distance",
                // Zone 161, 2025-01-15 08h : 3 courses valides (durées 10, 20, 30 min -> sum=60; dist 1.5, 2.5, 5.0 -> sum=9.0)
                "2025-01-15 08:05:00,2025-01-15 08:15:00,161,237,1.5",
                "2025-01-15 08:20:00,2025-01-15 08:40:00,161,238,2.5",
                "2025-01-15 08:45:00,2025-01-15 09:15:00,161,140,5.0",
                // Zone 237, 2025-01-15 09h : 1 course valide avec durée négative & distance manquante (comptée=1, mesures neutralisées)
                "2025-01-15 09:10:00,2025-01-15 09:05:00,237,161,",
                // T02 : Date illisible -> rejetée
                "BAD_DATE,2025-01-15 10:15:00,161,237,2.0",
                // T02 : PULocationID absent -> rejeté
                "2025-01-15 10:00:00,2025-01-15 10:15:00,,237,2.0"
        );
        Files.writeString(inputFile, csv);

        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", "file:///");
        conf.set("mapreduce.framework.name", "local");
        conf.set("p04.allowed.train.months", "2025-01,2025-02");
        conf.setBoolean("p04.strict.leakage", true);

        HourlyDemandJob jobRunner = new HourlyDemandJob();
        jobRunner.setConf(conf);
        int code = jobRunner.run(new String[]{inputFile.toString(), outputDir.toString()});
        assertEquals(0, code);

        List<String> lines = Files.readAllLines(outputDir.resolve("part-r-00000"))
                .stream().filter(l -> !l.isBlank()).collect(Collectors.toList());
        assertEquals(2, lines.size());

        // Zone 161, 2025-01-15, 08 : count=3, sum_dur=60.000, sum_dist=9.000, avg_dur=20.000, avg_dist=3.000
        assertTrue(lines.contains("161,2025-01-15,08,3,60.000,9.000,20.000,3.000"),
                "Sortie inattendue pour 161: " + lines);
        // Zone 237, 2025-01-15, 09 : count=1, sum_dur=0.000, sum_dist=0.000
        assertTrue(lines.contains("237,2025-01-15,09,1,0.000,0.000,0.000,0.000"),
                "Sortie inattendue pour 237: " + lines);
    }

    @Test
    void testT05TemporalLeakageRefused(@TempDir java.nio.file.Path tempDir) throws Exception {
        java.nio.file.Path inputFile = tempDir.resolve("train_with_march_leakage.csv");
        java.nio.file.Path outputDir = tempDir.resolve("mr1_leak_out");

        String csv = String.join("\n",
                "pickup_datetime,dropoff_datetime,PULocationID,DOLocationID,trip_distance",
                "2025-01-15 08:05:00,2025-01-15 08:15:00,161,237,1.5",
                // Fuite temporelle : mars 2025 introduit dans l'entraînement !
                "2025-03-02 08:05:00,2025-03-02 08:15:00,161,237,1.5"
        );
        Files.writeString(inputFile, csv);

        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", "file:///");
        conf.set("mapreduce.framework.name", "local");
        conf.set("p04.allowed.train.months", "2025-01,2025-02");
        conf.setBoolean("p04.strict.leakage", true);

        HourlyDemandJob jobRunner = new HourlyDemandJob();
        jobRunner.setConf(conf);
        int code = jobRunner.run(new String[]{inputFile.toString(), outputDir.toString()});
        assertNotEquals(0, code, "Le job MR1 doit échouer si mars 2025 est injecté dans l'historique !");
    }

    @Test
    void testNoSilentOverwrite(@TempDir java.nio.file.Path tempDir) throws Exception {
        java.nio.file.Path inputFile = tempDir.resolve("train.csv");
        java.nio.file.Path outputDir = tempDir.resolve("existing_out");
        Files.writeString(inputFile, "pickup_datetime,dropoff_datetime,PULocationID,DOLocationID,trip_distance\n");
        Files.createDirectories(outputDir);

        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", "file:///");
        conf.set("mapreduce.framework.name", "local");

        HourlyDemandJob jobRunner = new HourlyDemandJob();
        jobRunner.setConf(conf);
        assertThrows(IllegalStateException.class,
                () -> jobRunner.run(new String[]{inputFile.toString(), outputDir.toString()}));
    }
}
