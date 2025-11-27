package chargewise.jobs;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import chargewise.config.Paths;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.util.List;

import static org.apache.spark.sql.functions.col;

public class dcfcMapJsonJob {
    public static void run(SparkSession spark) throws IOException {
        // Read per-station DCFC data from H3 file in HDFS
        Dataset<Row> dcfcH3Cells = spark.read().parquet(Paths.H3_MAIN_PATH)
            .select(
                col("station_id"),
                col("name"),
                col("lat"),
                col("lon"),
                col("city"),
                col("state"),
                col("zip"),
                col("dc_fast_ports"),
                col("h3_cell")
            )
            .filter(col("lat").isNotNull().and(col("lon").isNotNull()));

        List<Row> stationRows = dcfcH3Cells.collectAsList();

        // Ensure output directory exists
        File outFile = new File(Paths.DCFC_MAPJSON_PATH);
        File parent = outFile.getParentFile();
        if (parent != null && !parent.exists()) {
            parent.mkdirs();
        }

        // This Filewriter will make the GeoJSON output file, not write to debug
        try (FileWriter fw = new FileWriter(outFile, false)) {
            fw.write("{\"type\":\"FeatureCollection\",\"features\":[\n");

            boolean first = true;
            for (Row row : stationRows) {
                double lat = row.getAs("lat");
                double lon = row.getAs("lon");

                if (Double.isNaN(lat) || Double.isNaN(lon)) {
                    continue;
                }

                Long stationId    = row.getAs("station_id");
                String name       = row.getAs("name");
                String city       = row.getAs("city");
                String state      = row.getAs("state");
                String zip        = row.getAs("zip");
                Long dcPorts      = row.getAs("dc_fast_ports");
                String h3Cell     = row.getAs("h3_cell");

                if (!first) {
                    fw.write(",\n");
                }
                first = false;

                String featureJson = buildFeatureJson(
                        stationId,
                        name,
                        lat,
                        lon,
                        city,
                        state,
                        zip,
                        dcPorts,
                        h3Cell
                );
                fw.write(featureJson);
            }

            fw.write("\n]}\n");
        }
    }

    // Build one GeoJSON Feature for a station
    private static String buildFeatureJson(
        Long stationId, String name, double lat, double lon, String city,
        String state, String zip, Long dcPorts, String h3Cell) {
        
        StringBuilder sb = new StringBuilder();
        sb.append("  {\"type\":\"Feature\",");
        sb.append("\"geometry\":{");
        sb.append("\"type\":\"Point\",\"coordinates\":[");
        sb.append(lon).append(",").append(lat);
        sb.append("]},");
        sb.append("\"properties\":{");

        // Minimal JSON escaping for strings
        sb.append("\"station_id\":").append(stationId == null ? "null" : stationId).append(",");
        sb.append("\"name\":").append(toJsonString(name)).append(",");
        sb.append("\"city\":").append(toJsonString(city)).append(",");
        sb.append("\"state\":").append(toJsonString(state)).append(",");
        sb.append("\"zip\":").append(toJsonString(zip)).append(",");
        sb.append("\"dc_fast_ports\":").append(dcPorts == null ? "null" : dcPorts).append(",");
        sb.append("\"h3_cell\":").append(toJsonString(h3Cell));

        sb.append("}}");
        return sb.toString();
    }

    // Wrap string in quotes and escape backslash & double quote
    private static String toJsonString(String s) {
        if (s == null) {
            return "null";
        }
        String escaped = s.replace("\\", "\\\\").replace("\"", "\\\"");
        return "\"" + escaped + "\"";
    }
}
