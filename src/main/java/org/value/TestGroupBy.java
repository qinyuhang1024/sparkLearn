package org.value;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.Function;

import java.util.Arrays;

/**
 *
 */
public class TestGroupBy {
    public static void main(String[] args) {
        SparkConf conf = new SparkConf();
        conf.setMaster("local");
        conf.setAppName("TestGroupBy");
        JavaSparkContext sc = new JavaSparkContext(conf);

        JavaRDD<Integer> integerJavaRDD = sc.parallelize(Arrays.asList(1, 2, 3, 4, 5, 6, 7), 3);
        JavaPairRDD<String, Iterable<Integer>> groupByRDD = integerJavaRDD.groupBy(i -> i % 2 == 0 ? "偶数" : "奇数");
        System.out.println(groupByRDD.collect());
        JavaPairRDD<String, Iterable<Integer>> groupByRDD1 = integerJavaRDD.groupBy(
                new Function<Integer, String>() {
                    @Override
                    public String call(Integer v1) throws Exception {
                        int mod = v1 % 3;
                        if (mod == 0) {
                            return "mod is 0";
                        } else if (mod == 1) {
                            return "mod is 1";
                        } else {
                            return "mod is 2";
                        }
                    }
                }

        );
        System.out.println(groupByRDD1.collect());

    }

}
