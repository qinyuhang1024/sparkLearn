package org.value;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;

import java.util.Arrays;
import java.util.Map;

public class TestCountByKey {
    public static void main(String[] args)
    {
        SparkConf conf=new SparkConf();
        conf.setAppName("test");
        conf.setMaster("local");
        JavaSparkContext sc=new JavaSparkContext(conf);
        JavaPairRDD<String,Integer> pairRDD=sc.parallelizePairs(Arrays.asList(
                new Tuple2<>("b",2),
                new Tuple2<>("a",1),
                new Tuple2<>("a",3),
                new Tuple2<>("b",4),
                new Tuple2<>("c",5)
        ));
        Map<String,Long> map= pairRDD.countByKey();
        System.out.println(map);
        sc.stop();
    }
}
