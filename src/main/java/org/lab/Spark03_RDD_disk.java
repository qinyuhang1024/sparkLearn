package org.lab;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;

import java.util.List;

/**
 * 创建RDD:从磁盘读取数据创建
 */
public class Spark03_RDD_disk {
    public static void main(String[] args) {
        final SparkConf conf=new SparkConf();
        conf.setMaster("local");
        conf.setAppName("sparkTest");
        final JavaSparkContext jsc=new JavaSparkContext(conf);
        final JavaRDD<String> rdd= jsc.textFile("E:\\Learn\\SparkTest\\SparkTest\\data\\test.txt");
        rdd.saveAsTextFile("output");
        final List<String> collect=rdd.collect();
        collect.forEach(System.out::println);
        jsc.close();
    }
}
