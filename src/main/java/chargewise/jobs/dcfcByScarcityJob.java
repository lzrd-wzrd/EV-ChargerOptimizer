package chargewise.jobs;

import com.uber.h3core.H3Core;
import org.apache.spark.sql.*;
import org.apache.spark.sql.types.*;

import java.io.FileWriter;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.HashMap;
import java.util.ArrayList;

import static org.apache.spark.sql.functions.*;

import chargewise.config.Paths;

public class dcfcByScarcityJob {
    private static final int H3_CELL_NEIGHBOR_RING = 2;
    private static final long DCFC_PORT_THRESHOLD = 4;

    // May move this class to a separate file if needed elsewhere later
    private static class CellSummary {
        String h3Cell;
        double lat;
        double lon;
        long stationCount;
        long totalPorts;

        CellSummary(String h3Cell, double lat, double lon, long stationCount, long totalPorts) {
            this.h3Cell = h3Cell;
            this.lat = lat;
            this.lon = lon;
            this.stationCount = stationCount;
            this.totalPorts = totalPorts;
        }
    }

    public static void run(SparkSession spark) throws IOException {
        // Read H3 data from HDFS
        Dataset<Row> dcfcH3 = spark.read().parquet(Paths.H3_MAIN_PATH)
            .select("h3_cell", "lat", "lon", "dc_fast_ports");

        // Dataset with DCFC info by H3 cell
        Dataset<Row> dcfcByH3Cell = dcfcH3.groupBy(col("h3_cell"))
            .agg(
                count("*").alias("station_count"),
                sum("dc_fast_ports").alias("total_ports"),
                avg("lat").alias("lat"),
                avg("lon").alias("lon")
            );
        List<Row> H3CellRows = dcfcByH3Cell.collectAsList();

        // Build a map for fast lookups by H3 cell
        Map<String, CellSummary> H3CellMap = new HashMap<>();

        for (Row row : H3CellRows) {
            String h3 = row.getAs("h3_cell");
            double lat = row.getAs("lat");
            double lon = row.getAs("lon");
            long stationCount = row.getAs("station_count");
            long ports = row.getAs("total_ports");
            H3CellMap.put(h3, new CellSummary(h3, lat, lon, stationCount, ports));
        }

        // 3) Use H3 neighbors to compute neighborhood coverage & scarcity
        H3Core h3Core;
        try {
            h3Core = H3Core.newInstance();
        } catch (IOException e) {
            throw new IOException(e);
        }
        java.util.List<Row> outputRows = new ArrayList<>();

        for (CellSummary cell : H3CellMap.values()) {
            long neighborStations = 0;
            long neighborPorts = 0;

            /*
             H3 "disk" includes the center cell and rings around it. A disk is
             all cells within k-distance of the center. Since NEIGHBOR_RING is 2,
             this includes the center cell plus two rings around it.
            */
            List<String> localNeighborhood = h3Core.gridDisk(cell.h3Cell, H3_CELL_NEIGHBOR_RING);

            for (String neighborCell : localNeighborhood) {
                CellSummary neighbor = H3CellMap.get(neighborCell);
                if (neighbor != null) {
                    neighborStations += neighbor.stationCount;
                    neighborPorts += neighbor.totalPorts;
                }
            }

            // Neighbor cell scores "higher" scarcity score if fewer ports
            // are found within the neighborhood, priority for new DCFC stations
            double scarcityScore = 1.0 / (neighborPorts + 1.0);
            boolean isCandidate = (neighborPorts < DCFC_PORT_THRESHOLD);

            Row output = RowFactory.create(
                cell.h3Cell, cell.lat, cell.lon, cell.stationCount, cell.totalPorts, 
                neighborStations, neighborPorts, scarcityScore, isCandidate
            );
            outputRows.add(output);
        }

        // Build a schema and dataset from the new rows above
        StructType scarcitySchema = new StructType()
                .add("h3_cell", DataTypes.StringType, false)
                .add("lat", DataTypes.DoubleType, true)
                .add("lon", DataTypes.DoubleType, true)
                .add("station_count", DataTypes.LongType, false)
                .add("total_ports", DataTypes.LongType, false)
                .add("neighbor_stations", DataTypes.LongType, false)
                .add("neighbor_ports", DataTypes.LongType, false)
                .add("scarcity_score", DataTypes.DoubleType, false)
                .add("is_candidate", DataTypes.BooleanType, false);

        Dataset<Row> scarcityDf = spark.createDataFrame(outputRows, scarcitySchema);

        // Write results to HDFS in Parquet and CSV formats
        scarcityDf.write()
                .mode(SaveMode.Overwrite)
                .parquet(Paths.DCFC_SCARCITY_PATH);

        scarcityDf.coalesce(1).write()
                .mode(SaveMode.Overwrite)
                .option("header", "true")
                .csv(Paths.DCFC_SCARCITY_CSV);

        /*
        Append scarcity statistics to the local debug output txt file when
        this job runs.
        */
        try (FileWriter fw = new FileWriter(Paths.LOCAL_DEBUG_STRING, true)) {
            fw.write("Total H3 cells: " + scarcityDf.count() + "\n\n");

            Dataset<Row> topScarce = scarcityDf
                .orderBy(col("scarcity_score").desc());

            fw.write("Top 20 Most Scarce H3 Cells\n");
            fw.write(String.format(
                    "%-18s %-10s %-10s %-14s %-12s %-17s %-15s %-15s %-12s\n",
                    "H3 Cell",
                    "Lat",
                    "Lon",
                    "Stations",
                    "Ports",
                    "NeighborStations",
                    "NeighborPorts",
                    "ScarcityScore",
                    "Candidate"
            ));

            for (Row row : topScarce.limit(20).collectAsList()) {
                fw.write(String.format(
                    "%-18s %-10.5f %-10.5f %-14d %-12d %-17d %-15d %-15.6f %-12s\n",
                    row.getAs("h3_cell"),
                    row.getAs("lat"),
                    row.getAs("lon"),
                    row.getAs("station_count"),
                    row.getAs("total_ports"),
                    row.getAs("neighbor_stations"),
                    row.getAs("neighbor_ports"),
                    row.getAs("scarcity_score"),
                    row.getAs("is_candidate").toString()
                ));
            }
            fw.write("\n");
        }
    }
}
