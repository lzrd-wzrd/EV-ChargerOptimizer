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

public class dcfcRecommendationMapJob {

    public static void run(SparkSession spark) throws IOException {

        // get existing stations
        Dataset<Row> stations = spark.read().parquet(Paths.H3_MAIN_PATH)
            .select("station_id", "name", "lat", "lon", "city", "state", "zip", "dc_fast_ports", "h3_cell")
            .filter(col("lat").isNotNull().and(col("lon").isNotNull()));

        // get recommendations from scarcity job
        Dataset<Row> recommendations = spark.read().parquet(Paths.DCFC_SCARCITY_PATH)
            .filter(col("is_candidate").equalTo(true))
            .orderBy(col("scarcity_score").desc())
            .limit(50);

        List<Row> stationList = stations.collectAsList();
        List<Row> recList = recommendations.collectAsList();

        File outFile = new File(Paths.DCFC_MAPJSON_PATH);
        if (!outFile.getParentFile().exists()) {
            outFile.getParentFile().mkdirs();
        }

        FileWriter writer = new FileWriter(outFile, false);
        writer.write("{\"type\":\"FeatureCollection\",\"features\":[\n");

        boolean first = true;

        // add existing stations to geojson
        for (Row row : stationList) {
            double lat = row.getAs("lat");
            double lon = row.getAs("lon");

            if (Double.isNaN(lat) || Double.isNaN(lon)) continue;

            if (!first) writer.write(",\n");
            first = false;

            writer.write("  {\"type\":\"Feature\",");
            writer.write("\"geometry\":{\"type\":\"Point\",\"coordinates\":[" + lon + "," + lat + "]},");
            writer.write("\"properties\":{");
            writer.write("\"type\":\"existing\",");
            writer.write("\"name\":" + jsonString(row.getAs("name")) + ",");
            writer.write("\"city\":" + jsonString(row.getAs("city")) + ",");
            writer.write("\"state\":" + jsonString(row.getAs("state")) + ",");
            writer.write("\"zip\":" + jsonString(row.getAs("zip")) + ",");
            writer.write("\"ports\":" + row.getAs("dc_fast_ports"));
            writer.write("}}");
        }

        // add recommended locations
        for (Row row : recList) {
            double lat = row.getAs("lat");
            double lon = row.getAs("lon");

            if (!first) writer.write(",\n");
            first = false;

            writer.write("  {\"type\":\"Feature\",");
            writer.write("\"geometry\":{\"type\":\"Point\",\"coordinates\":[" + lon + "," + lat + "]},");
            writer.write("\"properties\":{");
            writer.write("\"type\":\"recommendation\",");
            writer.write("\"h3\":\"" + row.getAs("h3_cell") + "\",");

            Long ports = row.getAs("neighbor_ports");
            writer.write("\"nearby_ports\":" + (ports == null ? 0 : ports) + ",");

            Double score = row.getAs("scarcity_score");
            writer.write("\"priority\":" + String.format("%.3f", score));
            writer.write("}}");
        }

        writer.write("\n]}\n");
        writer.close();

        System.out.println("Map created with " + stationList.size() + " stations and " + recList.size() + " recommendations");
    }

    private static String jsonString(String s) {
        if (s == null) return "null";
        s = s.replace("\\", "\\\\").replace("\"", "\\\"");
        return "\"" + s + "\"";
    }
}
