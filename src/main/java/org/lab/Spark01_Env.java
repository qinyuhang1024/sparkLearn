package org.lab;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;

import java.util.Arrays;
import java.util.List;

//import org.apache.spark.api.java.JavaDoubleRDD;
public class Spark01_Env {
    public static void main(String[] args)
    {
        final SparkConf conf = new SparkConf();
        conf.setMaster("local");
        conf.setAppName("sparkTest");
        final JavaSparkContext jsc =new JavaSparkContext(conf);
        final List<String> names= Arrays.asList("zhangsan","lisi","wangwu");
        final JavaRDD<String> rdd = jsc.parallelize(names);
        final List<String> collect=rdd.collect();
        collect.forEach(System.out::println);

        jsc.close();
    }
}
