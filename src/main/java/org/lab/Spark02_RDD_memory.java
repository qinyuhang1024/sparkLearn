package org.lab;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;

import java.util.Arrays;
import java.util.List;

/**
 * 构建RDD: 从内存Java对象中构建RDD
 */
public class Spark02_RDD_memory {
    public static void main(String[] args) {
        final SparkConf conf=new SparkConf();
        conf.setMaster("local");
        conf.setAppName("sparkTest");
        final JavaSparkContext jsc=new JavaSparkContext(conf);

        final List<String> names = Arrays.asList("zhangsan","lisi","wangwu");

        //从内存中读取list转为为RDD
        final JavaRDD<String> rdd=jsc.parallelize(names,4);
        //将RDD转化为JavaList
        final List<String> collect=rdd.collect();
        collect.forEach(System.out::println);
        jsc.close();

    }
}
