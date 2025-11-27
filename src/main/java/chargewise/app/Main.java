package chargewise.app;

import org.apache.spark.sql.SparkSession;

import java.io.FileWriter;

import chargewise.jobs.dcfcJob;
import chargewise.jobs.dcfcSummaryJob;
import chargewise.jobs.dcfcByScarcityJob;
import chargewise.config.Paths;

public class Main {
    public static void main(String[] args) throws Exception{
        if (args.length != 1) {
            throw new IllegalArgumentException(
                "Usage: chargewise.jar <job>"
                + "\nAvailable jobs: dcfc_fetch, dcfc_summary");
        }
        FileWriter fw = new FileWriter(Paths.LOCAL_DEBUG_STRING , true);
        String job = args[0];
        SparkSession spark = SparkSession
            .builder()
            .appName("ChargeWise Application")
            .getOrCreate();

        try {
            switch(job.toLowerCase()) {
                case "dcfc_fetch":
                    fw.write("Running DCFC Fetch Job...\n");
                    dcfcJob.run(spark);
                    break;
                case "dcfc_summary":
                    fw.write("Running DCFC Summary Job...\n");
                    dcfcSummaryJob.run(spark);
                    break;
                case "dcfc_scarcity":
                    fw.write("Running DCFC Scarcity Job...\n");
                    dcfcByScarcityJob.run(spark);
                    break;
                case "dcfc_mapjson":
                    fw.write("Running DCFC Map JSON Job...\n");
                    chargewise.jobs.dcfcMapJsonJob.run(spark);
                    break;
                default:
                    fw.write("Unknown job: " + job);
                    System.exit(1);
            }
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            fw.close();
            spark.stop();
        }
    }
}
