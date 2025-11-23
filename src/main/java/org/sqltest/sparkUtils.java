package org.sqltest;

import org.apache.spark.SparkConf;
import org.apache.spark.SparkContext;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;

public class sparkUtils {
    public static void main(String[] args) {

    }
    public static SparkSession getSparkSession1(){
        SparkSession sparkSession= SparkSession.builder()
                .appName("test")
                .master("local")
                .getOrCreate();
        return sparkSession;
    }
    public static SparkSession getSparkSession2()
    {
        SparkConf conf =new SparkConf();
        conf.setMaster("local");
        conf.setAppName("test");
        SparkSession sparkSession= SparkSession.builder()
                .config(conf)
                .getOrCreate();
        return sparkSession;
    }

    public static SparkContext getSparkContext1() {
       SparkConf conf =new SparkConf();
       conf.setMaster("local");
       conf.setAppName("test");
       SparkSession sparkSession =SparkSession.builder()
               .config(conf)
               .getOrCreate();
       SparkContext sc= sparkSession.sparkContext();
       return sc;
    }

    public static JavaSparkContext getJavaSparkContext1()
    {
        SparkConf conf =new SparkConf();
        conf.setMaster("local");
        conf.setAppName("test");
        JavaSparkContext sc =new JavaSparkContext(conf);
        return sc;
    }
    public static JavaSparkContext getJavaSparkContext2()
    {
        SparkConf conf =new SparkConf();
        conf.setMaster("local");
        conf.setAppName("test");
        SparkSession sparkSession =SparkSession.builder()
                .config(conf)
                .getOrCreate();
        JavaSparkContext sc =new JavaSparkContext(sparkSession.sparkContext());
        JavaSparkContext sc1=JavaSparkContext.fromSparkContext(sparkSession.sparkContext());
        SparkContext spark=JavaSparkContext.toSparkContext(sc);
        return sc;
    }

}
