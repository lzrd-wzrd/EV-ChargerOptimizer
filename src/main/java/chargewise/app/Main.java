package chargewise.app;

import org.apache.spark.sql.Row;

import java.io.FileWriter;
import java.io.IOException;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.SparkSession;


public class Main {
    public static void main(String[] args) throws IOException{
        SparkSession spark = SparkSession
            .builder()
            .appName("ChargeWise Application")
            .getOrCreate();

        Dataset<Row> sampleDataset = spark.range(0,1000).toDF();

        String msg = "Size of dataset: " + sampleDataset.count() + "\n";
        
        FileWriter fw = new FileWriter("Sample.txt");
        fw.write(msg);
        fw.close();

        spark.stop();
    }
}
