package chargewise.app;

import com.uber.h3core.H3Core;
import org.apache.spark.sql.api.java.UDF2;
import org.apache.spark.sql.types.DataTypes;

import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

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
import static org.apache.spark.sql.functions.callUDF;

public class dcfcJob {
    private static final String NREL_ALL_STATIONS_URL =
            "https://developer.nrel.gov/api/alt-fuel-stations/v1.json";

    private static final String NREL_API_KEY = "6AeJGoKV5fNpQjQuPdb3oYovblfwhbLQgUDAhR5Q";
    private static final String HDFS_JSON_PATH = 
        "hdfs://dorado.cs.colostate.edu:20040/user/tyseef/nrel_ev_stations.json";

    private static final int H3_RESOLUTION = 8;

    private static final H3Core H3;

    static {
        try {
            H3 = H3Core.newInstance();
        } catch (IOException e) {
            throw new RuntimeException("Failed to init H3Core", e);
        }
    }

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
        copyLocalFileToHDFS(rawJsonPath, HDFS_JSON_PATH);
        Dataset<Row> raw = spark.read().json(HDFS_JSON_PATH);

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

        // Register H3 UDF
        H3Core h3 = H3Core.newInstance();

        spark.udf().register(
                "latLonToH3",
                new UDF2<Double, Double, String>() {
                        @Override
                        public String call(Double lat, Double lon) {
                                if (lat == null || lon == null) return null;
                                return H3.latLngToCellAddress(lat, lon, H3_RESOLUTION);
                        }
                },
                DataTypes.StringType
        );

        Dataset<Row> dcfcH3 = dcfc.withColumn(
                "h3_cell",
                callUDF("latLonToH3", col("lat"), col("lon"))
        );

        long dcfcCount = dcfcH3.count();
        long h3Cells = dcfcH3.select("h3_cell").distinct().count();
        System.out.println("Number of DC fast charging stations found: " + dcfcCount);
        System.out.println("Distinct H3 cells at res " + H3_RESOLUTION + ": " + h3Cells);

        dcfcH3.show(20, false);

        // For Spark
        dcfcH3.write()
                .mode(SaveMode.Overwrite)
                .parquet("output/dcfc_stations_h3");
        
        // For debugging
        dcfcH3.write()
                .mode(SaveMode.Overwrite)
                .json("output/debug_dcfc_stations_h3");

        // Output to Sample.txt
        String msg = "H3 Res: " + H3_RESOLUTION + "\n" 
                + "CO Stations: " + dcfcCount + "\n"
                + "CO H3 Cells: " + h3Cells + "\n";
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

    private static void copyLocalFileToHDFS(String localPath, String hdfsPath) throws IOException {
        Configuration conf = new Configuration();

        conf.set("fs.defaultFS", "hdfs://dorado.cs.colostate.edu:20040");

        FileSystem fs = FileSystem.get(conf);
        Path source = new Path(localPath);
        Path dest = new Path(hdfsPath);

        fs.copyFromLocalFile(false, true, source, dest);
    }
}