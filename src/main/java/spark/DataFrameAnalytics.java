package spark;

import org.apache.spark.sql.*;
import org.apache.spark.sql.expressions.UserDefinedFunction;
import org.apache.spark.sql.types.DataTypes;
import static org.apache.spark.sql.functions.*;

import java.util.Arrays;
import java.util.List;

public class DataFrameAnalytics {
    private SparkSession spark;
    private final String filePath = ("src/main/resources/meteorite.json");
    private Dataset<Row> df;
    
    public DataFrameAnalytics(SparkSession spark) {
        this.spark = spark;
    }

    // Task 4.2a: Read and print schema
    public Dataset<Row> readMeteoriteData() {
        df = spark.read()
            .option("multiline", "true")
            .json(filePath);
        
        System.out.println("=== Meteorite Data Schema ===");
        df.printSchema();
        return df;
    }

    // Task 4.2b: Average Mass
    public void averageMass() {
        Row result = df.select(avg(col("mass").cast("double"))).first();
        double avgMass = result.getDouble(0);
        
        System.out.println("\n=== Average Mass ===");
        System.out.println("Average mass: " + avgMass);
    }

    // Task 4.2c: Fall Classification
    public void fallClassification() {
        Dataset<Row> counts = df.groupBy("fall")
            .count()
            .orderBy(desc("count"));
        
        System.out.println("\n=== Fall Classification ===");
        counts.show();
    }

    // Task 4.2d: No Coordinates
    public void noCoordinates() {
        // coordinates is an array: [longitude, latitude]
        // Extract latitude (index 1) and longitude (index 0) from the array
        Dataset<Row> missingCoords = df
            .filter(col("geolocation.coordinates").isNull()
                .or(size(col("geolocation.coordinates")).lt(2)))
            .orderBy(asc("year"));
        
        System.out.println("\n=== Meteorites with Missing Coordinates ===");
        missingCoords.show();
    }

    // Task 4.2e: Data Cleaning
  // Task 4.2e: Data Cleaning
public void dataCleaning() {
    double epsilon = 0.1;
    
    // coordinates[1] is latitude, coordinates[0] is longitude
    // reclat and reclong are TOP-LEVEL fields, not inside geolocation
    Dataset<Row> differing = df
        .filter(col("geolocation.coordinates").isNotNull()
            .and(col("reclat").isNotNull())  // Changed from geolocation.reclat
            .and(col("reclong").isNotNull()))  // Changed from geolocation.reclong
        .filter(abs(col("geolocation.coordinates").getItem(1).cast("double")
            .minus(col("reclat").cast("double"))).gt(epsilon)
            .or(abs(col("geolocation.coordinates").getItem(0).cast("double")
            .minus(col("reclong").cast("double"))).gt(epsilon)));
    
    System.out.println("\n=== Data Cleaning: Differing Coordinates ===");
    System.out.println("Records with differing lat/long (epsilon=0.1): " + differing.count());
    differing.select(col("name"), 
                        col("geolocation.coordinates").getItem(1).alias("geo_lat"),
                        col("reclat"), 
                        col("geolocation.coordinates").getItem(0).alias("geo_long"),
                        col("reclong")).show();
    
}


    // Task 4.2f: Point Distance (Haversine)
    public void pointDistance() {
        // Register Haversine UDF
        UserDefinedFunction haversine = udf(
            (Double lat1, Double lon1, Double lat2, Double lon2) -> {
                if (lat1 == null || lon1 == null || lat2 == null || lon2 == null) {
                    return null;
                }
                
                double R = 6371; // Earth's radius in km
                double dLat = Math.toRadians(lat2 - lat1);
                double dLon = Math.toRadians(lon2 - lon1);
                
                double a = Math.sin(dLat / 2) * Math.sin(dLat / 2) +
                          Math.cos(Math.toRadians(lat1)) * Math.cos(Math.toRadians(lat2)) *
                          Math.sin(dLon / 2) * Math.sin(dLon / 2);
                
                double c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
                return R * c;
            },
            DataTypes.DoubleType
        );
        
        spark.udf().register("haversine", haversine);
        
        // Extract latitude (index 1) and longitude (index 0) from coordinates array
        Dataset<Row> withCoords = df
            .filter(col("geolocation.coordinates").isNotNull()
                .and(size(col("geolocation.coordinates")).geq(2)))
            .select(col("name").as("name1"),
                   col("geolocation.coordinates").getItem(1).cast("double").as("lat1"),
                   col("geolocation.coordinates").getItem(0).cast("double").as("lon1"));
        
        Dataset<Row> crossJoin = withCoords
            .crossJoin(withCoords.select(
                col("name1").as("name2"),
                col("lat1").as("lat2"),
                col("lon1").as("lon2")))
            .filter(col("name1").lt(col("name2")));
        
        Dataset<Row> distances = crossJoin
            .withColumn("distance", 
                callUDF("haversine", col("lat1"), col("lon1"), col("lat2"), col("lon2")))
            .filter(col("distance").isNotNull())
            .orderBy(asc("distance"))
            .limit(15);
        
        System.out.println("\n=== 15 Closest Impact Pairs ===");
        distances.select("name1", "name2", "distance").show();
    }

    // Task 4.2g: Add Data Points
    public void addDataPoints() {
        // Create Encoder for GeoLocation
        Encoder<GeoLocation> geoEncoder = Encoders.bean(GeoLocation.class);
        
        // Extract coordinates from the geolocation struct
        // coordinates[0] is longitude, coordinates[1] is latitude
        Dataset<GeoLocation> originLocations = df
            .select(
                col("geolocation.type").as("type"),
                col("geolocation.coordinates").getItem(0).cast("double").as("longitude"),
                col("geolocation.coordinates").getItem(1).cast("double").as("latitude"))
            .filter(col("type").isNotNull())
            .as(geoEncoder);
        
        // Create list of 3 custom GeoLocation objects
        List<GeoLocation> customLocations = Arrays.asList(
            createGeoLocation("Point", 8.7667, 50.5833),  // Marburg
            createGeoLocation("Point", -74.0060, 40.7128), // New York
            createGeoLocation("Point", 139.6917, 35.6895)  // Tokyo
        );
        
        // Convert list to Dataset
        Dataset<Row> customRows = spark.createDataFrame(customLocations, GeoLocation.class);
        Dataset<GeoLocation> addedLocations = customRows
            .select(
                col("type"),
                col("longitude"),
                col("latitude"))
            .as(geoEncoder);
        
        // Union both datasets
        Dataset<GeoLocation> combined = originLocations.union(addedLocations);
        
        System.out.println("\n=== Combined GeoLocations ===");
        System.out.println("Total records: " + combined.count());
        combined.show(20);
    }
    
    private GeoLocation createGeoLocation(String type, double longitude, double latitude) {
        GeoLocation geo = new GeoLocation();
        geo.setType(type);
        geo.setLongitude(longitude);
        geo.setLatitude(latitude);
        return geo;
    }
}