package org.value;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Int;

import java.util.Arrays;
import java.util.List;

public class TestCount {
    public static void main(String[] args)
    {
        SparkConf conf =new SparkConf();
        conf.setMaster("local");
        conf.setAppName("test");
        JavaSparkContext sc=new JavaSparkContext(conf);
        JavaRDD<Integer> rdd=sc.parallelize(Arrays.asList(5,6,7,8,9,10));
        long count=rdd.count();
        System.out.println(count);
        Integer first=rdd.first();
        System.out.println(first);
        List<Integer> take=rdd.take(3);
        System.out.println(take);
        sc.stop();
    }
}
