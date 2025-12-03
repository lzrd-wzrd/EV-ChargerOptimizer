package chargewise.app;

import org.apache.spark.sql.SparkSession;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;

import chargewise.jobs.dcfcJob;
import chargewise.jobs.dcfcSummaryJob;
import chargewise.jobs.dcfcByScarcityJob;
import chargewise.jobs.dcfcRecommendationMapJob;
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
                case "dcfc_rec_map":
                    fw.write("Running DCFC Recommendation Map Job...\n");
                    dcfcRecommendationMapJob.run(spark);
                    break;
                default:
                    fw.write("Unknown job: " + job);
                    System.exit(1);
            }

        // runMap();

        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            fw.close();
            spark.stop();
        }
    }

    private static void runMap() {
        String python = "python3"; 
        String scriptPath = "src/main/java/chargewise/visualize_dcfc_map.py";

        ProcessBuilder pb = new ProcessBuilder(python, scriptPath);

        pb.directory(new File(System.getProperty("user.dir")));
        pb.inheritIO();

        try {
            Process process = pb.start();
            int exitCode = process.waitFor();
            if (exitCode != 0) {
                System.err.println("Python map script exited with code " + exitCode);
            }
        } catch (IOException | InterruptedException e) {
            e.printStackTrace();
        }
    }
}
