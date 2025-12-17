package spark;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;

import java.io.IOException;

public class Main {
    public static void main(String[] args) throws IOException {
        // Configure Spark
        SparkConf conf = new SparkConf()
            .setAppName("NoSQL Exercise 4")
            .setMaster("local[*]")
            .set("spark.driver.host", "127.0.0.1")  // Changed from bindAddress
            .set("spark.driver.port", "4041")
            .set("spark.sql.codegen.wholeStage", "false")  // Add this to fix classloader issue
            .set("spark.ui.enabled", "false");  // Optional: disable UI to avoid port conflicts
        
        // Create Spark Context for RDD operations
        JavaSparkContext sc = new JavaSparkContext(conf);
        sc.setLogLevel("ERROR"); // Reduce logging verbosity
        
        // Create Spark Session for DataFrame operations
        SparkSession spark = SparkSession.builder()
            .config(conf)
            .getOrCreate();
        
        System.out.println("========================================");
        System.out.println("TASK 4.1: Map Reduce and RDDs");
        System.out.println("========================================");

        MapReduceSpark mapReduce = new MapReduceSpark(sc);

        try {
            mapReduce.wordCount();
            mapReduce.longestWords();
            mapReduce.averageWordLength();
            mapReduce.anagramm();
            mapReduce.consecutiveWords();
        } catch (Exception e) {
            System.err.println("Error in Task 4.1: " + e.getMessage());
            e.printStackTrace();
        }
        
        System.out.println("\n========================================");
        System.out.println("TASK 4.2: Spark DataFrames");
        System.out.println("========================================");
        
        DataFrameAnalytics dfAnalytics = new DataFrameAnalytics(spark);
        
        try {
            dfAnalytics.readMeteoriteData();
            dfAnalytics.averageMass();
            dfAnalytics.fallClassification();
            dfAnalytics.noCoordinates();
            dfAnalytics.dataCleaning();
            dfAnalytics.pointDistance();
            dfAnalytics.addDataPoints();
        } catch (Exception e) {
            System.err.println("Error in Task 4.2: " + e.getMessage());
            e.printStackTrace();
        }
        
        // Clean up
        sc.close();
        spark.close();
        
        System.out.println("\n========================================");
        System.out.println("All tasks completed!");
        System.out.println("========================================");
    }
}