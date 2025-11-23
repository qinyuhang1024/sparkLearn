package org.value;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.Function;
import scala.Tuple2;

import java.util.Arrays;

/**
 * 作用: 对键值对 RDD 中的每个值应用一个函数，而键保持不变
 *
 * 输入: (K, V) → 函数 V → U → 输出: (K, U)
 *
 * 特点: 只转换值，不改变键和分区结构
 */
public class TestMapValues {
    public static void main(String[] args) {
        SparkConf conf = new SparkConf();
        conf.setMaster("local");
        conf.setAppName("testSortBy");
        JavaSparkContext sc = new JavaSparkContext(conf);
        JavaPairRDD<String,String> rdd=sc.parallelizePairs(Arrays.asList(new Tuple2<>("k","v"),
                new Tuple2<>("k1","v1"),new Tuple2<>("k2","v2")));
        System.out.println(rdd.collect());
        JavaPairRDD<String,String> rdd1=rdd.mapValues(s->s+"||test");
        System.out.println(rdd1.collect());
        JavaPairRDD<String,String> rdd2=rdd.mapValues(new Function<String, String>() {
            @Override
            public String call(String v1) throws Exception {
                return v1+"test";
            }});
        System.out.println(rdd2.collect());
     }
}
