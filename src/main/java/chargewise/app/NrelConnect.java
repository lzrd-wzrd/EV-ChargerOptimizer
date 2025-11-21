package chargewise.app;

import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;

import java.io.FileWriter;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Paths;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.explode;

public class NrelConnect {
    private static final String NREL_ALL_STATIONS_URL =
            "https://developer.nrel.gov/api/alt-fuel-stations/v1.json";

    private static final String NREL_API_KEY = "6AeJGoKV5fNpQjQuPdb3oYovblfwhbLQgUDAhR5Q";

    public static void run(SparkSession spark) throws Exception {
        String url = NREL_ALL_STATIONS_URL
                + "?fuel_type=ELEC"
                + "&status=E"
                + "&access=public"
                + "&state=CO"
                + "&limit=all"
                + "&api_key=" + NREL_API_KEY;

        System.out.println("Calling NREL API: " + url);

        String rawJsonPath = "nrel_ev_stations.json";
        fetchFromNrel(url, rawJsonPath);
        Dataset<Row> raw = spark.read().json(rawJsonPath);

        Column fuelStationsCol = col("fuel_stations");
        Dataset<Row> exploded = raw.select(explode(fuelStationsCol).alias("station"));

        // Filter to DC fast chargers, select fields
        Dataset<Row> dcfc = exploded
                .filter(col("station.ev_dc_fast_num").gt(0))
                .select(
                        col("station.id").alias("station_id"),
                        col("station.station_name").alias("name"),
                        col("station.status_code").alias("status"),
                        col("station.latitude").alias("lat"),
                        col("station.longitude").alias("lon"),
                        col("station.street_address").alias("street"),
                        col("station.city").alias("city"),
                        col("station.state").alias("state"),
                        col("station.zip").alias("zip"),
                        col("station.ev_dc_fast_num").alias("dc_fast_ports")
                );

        long dcfcCount = dcfc.count();
        System.out.println("Number of DC fast charging stations found: " + dcfcCount);

        dcfc.show(20, false);

        dcfc.write()
                .mode(SaveMode.Overwrite)
                .json("output/dcfc_stations");

        // Check output
        String msg = "DCFC stations fetched from NREL: " + dcfcCount + "\n";
        try (FileWriter fw = new FileWriter("Sample.txt", true)) {
            fw.write(msg);
            fw.close();
        }
    }

    private static void fetchFromNrel(String url, String outputPath) throws IOException, InterruptedException {
        /***
         * Fetches DCFC data from Nrel
         * Outputs to JSON: nrel_ev_stations.json
         */
        HttpClient client = HttpClient.newHttpClient();

        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .GET()
                .build();

        HttpResponse<InputStream> response =
            client.send(request, HttpResponse.BodyHandlers.ofInputStream());

        int status = response.statusCode();
        if (status != 200) {
            throw new IOException("NREL API request failed. HTTP " + status);
        }

        try (InputStream in = response.body();
            OutputStream out = Files.newOutputStream(Paths.get(outputPath))) {
            in.transferTo(out);
        }
        
    }
}