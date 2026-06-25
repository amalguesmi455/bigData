package ma.bigdata.sales.streaming;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.round;
import static org.apache.spark.sql.functions.sum;

public class SalesStreamingByCity {
    public static void main(String[] args) throws Exception {
        String inputPath = args.length >= 1 ? args[0] : "/project/streaming/input";
        String checkpointPath = args.length >= 2 ? args[1] : "/project/streaming/checkpoint/sales-by-city";
        String outputPath = args.length >= 3 ? args[2] : "/project/streaming/output/sales-by-city";

        SparkSession spark = SparkSession.builder()
                .appName("Sales Streaming By City")
                .config("spark.sql.shuffle.partitions", "2")
                .getOrCreate();

        spark.sparkContext().setLogLevel("WARN");

        StructType schema = new StructType()
                .add("date", DataTypes.StringType)
                .add("ville", DataTypes.StringType)
                .add("produit", DataTypes.StringType)
                .add("quantite", DataTypes.IntegerType)
                .add("prix_unitaire", DataTypes.DoubleType);

        Dataset<Row> sales = spark.readStream()
                .option("header", "true")
                .option("sep", ";")
                .schema(schema)
                .csv(inputPath);

        Dataset<Row> totalsByCity = sales
                .withColumn("chiffre_affaires", col("quantite").multiply(col("prix_unitaire")))
                .groupBy(col("ville"))
                .agg(
                        round(sum("chiffre_affaires"), 2).alias("chiffre_affaires_total"),
                        sum("quantite").alias("quantite_totale")
                );

        StreamingQuery query = totalsByCity.writeStream()
                .outputMode("complete")
                .foreachBatch((batch, batchId) -> {
                    System.out.println("===== Batch " + batchId + " : chiffre d'affaires par ville =====");
                    Dataset<Row> orderedBatch = batch.orderBy(col("ville"));
                    orderedBatch.show(50, false);

                    orderedBatch.coalesce(1)
                            .write()
                            .mode("overwrite")
                            .option("header", "true")
                            .option("sep", ";")
                            .csv(outputPath);
                })
                .option("checkpointLocation", checkpointPath)
                .trigger(Trigger.ProcessingTime("2 seconds"))
                .start();

        query.awaitTermination();
    }
}
