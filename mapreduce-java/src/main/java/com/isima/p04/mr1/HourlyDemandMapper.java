package com.isima.p04.mr1;

import com.isima.p04.common.P04Counters;
import com.isima.p04.common.TripMetricsWritable;
import com.isima.p04.common.ZoneDateHourWritable;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

/**
 * Mapper MR1 : valide les enregistrements CSV normalisés, applique le garde-fou anti-fuite
 * temporelle (janvier-février uniquement) et émet ((zone, date, heure), (1, durée, distance)).
 */
public class HourlyDemandMapper extends Mapper<LongWritable, Text, ZoneDateHourWritable, TripMetricsWritable> {

    private static final DateTimeFormatter DT_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final ZoneId NY_ZONE = ZoneId.of("America/New_York");

    private final ZoneDateHourWritable outKey = new ZoneDateHourWritable();
    private final TripMetricsWritable outVal = new TripMetricsWritable();

    private Set<String> allowedMonths;
    private boolean strictLeakage;
    private int maxZoneId;

    @Override
    protected void setup(Context context) {
        Configuration conf = context.getConfiguration();
        String monthsRaw = conf.get("p04.allowed.train.months", "2025-01,2025-02");
        allowedMonths = new HashSet<>();
        for (String m : monthsRaw.split(",")) {
            String trimmed = m.trim();
            if (!trimmed.isEmpty()) {
                allowedMonths.add(trimmed);
            }
        }
        strictLeakage = conf.getBoolean("p04.strict.leakage", true);
        maxZoneId = conf.getInt("p04.max.zone.id", 265);
    }

    @Override
    protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString().trim();
        if (line.isEmpty()) {
            return;
        }

        context.getCounter(P04Counters.ANALYZED_LINES).increment(1);

        // Ignorer l'en-tête CSV
        if (line.startsWith("pickup_datetime")) {
            context.getCounter(P04Counters.REJECTED_HEADER).increment(1);
            return;
        }

        // Format attendu : pickup_datetime,dropoff_datetime,PULocationID,DOLocationID,trip_distance
        String[] parts = line.split(",", -1);
        if (parts.length < 5) {
            context.getCounter(P04Counters.REJECTED_MALFORMED).increment(1);
            return;
        }

        String pickupStr = parts[0].trim();
        String dropoffStr = parts[1].trim();
        String puZoneStr = parts[2].trim();
        String distStr = parts[4].trim();

        // 1. Validation de l'horodatage de prise en charge
        LocalDateTime pickupLocal;
        try {
            pickupLocal = LocalDateTime.parse(pickupStr, DT_FORMATTER);
        } catch (DateTimeParseException e) {
            context.getCounter(P04Counters.REJECTED_INVALID_DATE).increment(1);
            return;
        }

        ZonedDateTime pickupZdt = pickupLocal.atZone(NY_ZONE);
        String yearMonth = String.format("%04d-%02d", pickupZdt.getYear(), pickupZdt.getMonthValue());

        // 2. Garde-fou anti-fuite temporelle (T05 / NF02 : interdiction d'inclure mars dans la référence)
        if (!allowedMonths.contains(yearMonth)) {
            context.getCounter(P04Counters.REJECTED_TEMPORAL_LEAKAGE).increment(1);
            if (strictLeakage) {
                throw new IOException("Fuite temporelle détectée dans les données historiques : mois "
                        + yearMonth + " interdit (autorisés : " + Arrays.toString(allowedMonths.toArray()) + ")");
            }
            return;
        }

        // 3. Validation de la zone de prise en charge (PULocationID)
        int puZone;
        try {
            puZone = Integer.parseInt(puZoneStr);
            if (puZone <= 0 || puZone > maxZoneId) {
                context.getCounter(P04Counters.REJECTED_INVALID_ZONE).increment(1);
                return;
            }
        } catch (NumberFormatException e) {
            context.getCounter(P04Counters.REJECTED_INVALID_ZONE).increment(1);
            return;
        }

        // 4. Contrôle de durée (une durée négative ou illisible est neutralisée sans rejeter le comptage)
        double durationMinutes = 0.0;
        long validDurationCount = 0;
        try {
            LocalDateTime dropoffLocal = LocalDateTime.parse(dropoffStr, DT_FORMATTER);
            ZonedDateTime dropoffZdt = dropoffLocal.atZone(NY_ZONE);
            long seconds = Duration.between(pickupZdt, dropoffZdt).getSeconds();
            if (seconds >= 0) {
                durationMinutes = seconds / 60.0;
                validDurationCount = 1;
            } else {
                context.getCounter(P04Counters.INVALID_DURATION_NEUTRALIZED).increment(1);
            }
        } catch (DateTimeParseException e) {
            context.getCounter(P04Counters.INVALID_DURATION_NEUTRALIZED).increment(1);
        }

        // 5. Contrôle de distance (une distance manquante/négative est neutralisée sans rejeter le comptage)
        double distanceMiles = 0.0;
        long validDistanceCount = 0;
        if (!distStr.isEmpty()) {
            try {
                double parsedDist = Double.parseDouble(distStr);
                if (parsedDist >= 0.0 && !Double.isNaN(parsedDist) && !Double.isInfinite(parsedDist)) {
                    distanceMiles = parsedDist;
                    validDistanceCount = 1;
                } else {
                    context.getCounter(P04Counters.MISSING_DISTANCE_NEUTRALIZED).increment(1);
                }
            } catch (NumberFormatException e) {
                context.getCounter(P04Counters.MISSING_DISTANCE_NEUTRALIZED).increment(1);
            }
        } else {
            context.getCounter(P04Counters.MISSING_DISTANCE_NEUTRALIZED).increment(1);
        }

        String dateStr = String.format("%04d-%02d-%02d",
                pickupZdt.getYear(), pickupZdt.getMonthValue(), pickupZdt.getDayOfMonth());
        int hour = pickupZdt.getHour();

        outKey.set(puZone, dateStr, hour);
        outVal.set(1L, durationMinutes, validDurationCount, distanceMiles, validDistanceCount);
        context.getCounter(P04Counters.VALID_TRIPS).increment(1);
        context.write(outKey, outVal);
    }
}
