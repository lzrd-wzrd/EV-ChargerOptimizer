package chargewise.jobs;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.sum;
import static org.apache.spark.sql.functions.desc;

import java.io.FileWriter;
import java.io.IOException;
import java.util.List;

import chargewise.config.Paths;

public class dcfcSummaryJob {
     public static void run(SparkSession spark) throws IOException{
        FileWriter fw = new FileWriter(Paths.LOCAL_DEBUG_STRING , true);

        System.out.println("Reading DCFC table from: " + Paths.H3_MAIN_PATH);
        Dataset<Row> dcfcH3Cells = spark.read().parquet(Paths.H3_MAIN_PATH);

        // Summary statistics
        long stationCount = dcfcH3Cells.count();
        long distinctCells = dcfcH3Cells.select("h3_cell").distinct().count();
        Row portsByRow = dcfcH3Cells.agg(sum("dc_fast_ports").alias("total_ports")).first();
        long totalPorts = portsByRow.getLong(0);

        // Outputs can be commented out or removed later
        fw.write("DCFC Global Summary\n");
        fw.write("Total stations:      " + stationCount + "\n");
        fw.write("Distinct H3 cells:   " + distinctCells + "\n");
        fw.write("Total DC fast ports: " + totalPorts + "\n");

        // Summary by city
        Dataset<Row> sumByCity = dcfcH3Cells
            .groupBy(col("city"), col("state"))
            .agg(
                count("*").alias("stations"),
                sum("dc_fast_ports").alias("total_ports")
            )
            .orderBy(desc("stations"));

        /*
        Outputs can be commented out or removed later. The below is equivalent to:
        sumByCity.show(20, false);
        */ 
        fw.write("Top 20 Cities by Station Count\n");
        List<Row> cityRows = sumByCity.takeAsList(20);
        for (Row row : cityRows) {
            fw.write(row.toString());
            fw.write("\n");
        }

        // Write city summary to HDFS
        sumByCity.write()
                .mode(SaveMode.Overwrite)
                .parquet(Paths.SUMMARY_CITY_PATH);

        // Summary by H3 cell
        Dataset<Row> sumByH3 = dcfcH3Cells
            .groupBy(col("h3_cell"))
            .agg(
                count("*").alias("stations"),
                sum("dc_fast_ports").alias("total_ports")
            )
            .orderBy(desc("stations"));
        
        /*
        Outputs can be commented out or removed later. The below is equivalent to:
        sumByH3.show(20, false);
        */ 
        fw.write("Top 20 H3 Cells by Station Count\n");
        List<Row> h3Rows = sumByH3.takeAsList(20);
        for (Row row : h3Rows) {
            fw.write(row.toString());
            fw.write("\n");
        }

        // Write H3 summary to HDFS
        sumByH3.write()
            .mode(SaveMode.Overwrite)
            .parquet(Paths.SUMMARY_H3_PATH);

        System.out.println("Wrote H3 summary to: " + Paths.SUMMARY_H3_PATH);
        fw.close();
    }
}
