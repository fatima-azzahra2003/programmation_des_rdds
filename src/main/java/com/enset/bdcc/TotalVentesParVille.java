package com.enset.bdcc;

import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import static org.apache.spark.sql.functions.*;

public class TotalVentesParVille {
    public static void main(String[] args) {

        // Créer la session Spark
        SparkSession spark = SparkSession.builder()
                .appName("TotalVentesParVille")
                .master("local[*]")
                .getOrCreate();

        // Lire le fichier ventes.txt
        String path = "ventes.txt";

        Dataset<Row> df = spark.read()
                .option("header", "true") // si le fichier a une ligne d'en-tête
                .option("inferSchema", "true")
                .csv(path);

        df.show();



        // Calculer le total des ventes par ville
        Dataset<Row> result = df.groupBy("ville")
                .agg(sum("prix").alias("total_ventes"));

        result.show();

        // Sauvegarder le résultat
        result.write().option("header", "true").csv("total_ventes_par_ville");

        spark.stop();
    }
}
