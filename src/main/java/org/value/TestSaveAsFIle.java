package org.value;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;

import java.util.Arrays;

public class TestSaveAsFIle {
    public static void main(String[] args)
    {
        SparkConf conf =new SparkConf();
        conf.setMaster("local");
        conf.setAppName("test");
        JavaSparkContext sc=new JavaSparkContext(conf);
        JavaRDD<Integer> integerJavaRDD= sc.parallelize(Arrays.asList(1,2,3,4,5,6,7,8,9,10),3);
        integerJavaRDD.saveAsTextFile("data/output");
        integerJavaRDD.saveAsObjectFile("data/output2");
        sc.stop();

    }
}
