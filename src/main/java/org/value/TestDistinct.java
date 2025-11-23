package org.value;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Int;

import java.util.Arrays;

/**
 * 去重
 * 底层使用分布式分组去重  所有速度比较慢,但是不会OOM
 * 存在shuffle过程，结果顺序会被打乱
 */
public class TestDistinct {
    public static void main(String[] args) {
        SparkConf conf = new SparkConf();
        conf.setAppName("TestDistinct");
        conf.setMaster("local");
        JavaSparkContext sc= new JavaSparkContext(conf);
        JavaRDD<Integer> integerJavaRDD= sc.parallelize(Arrays.asList(1,1,2,3,4,5,6,7,7,8,8,9,9,10));
        System.out.println(integerJavaRDD.collect());

        JavaRDD<Integer> distinctRdd= integerJavaRDD.distinct();
        System.out.println(distinctRdd.collect());
        sc.stop();
    }
}
