package org.value;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.Function;

import java.util.Arrays;

/**
 * 该操作用于排序数据。在排序之前，可以将数据通过f函数进行处理，之后按照f函数处理的结果进行排序，默认为正序排列。排序后新产生的RDD的分区数与原RDD的分区数一致。Spark的排序结果是全局有序
 */
public class TestSortBy {
    public static void main(String[] args) {
        SparkConf conf = new SparkConf();
        conf.setMaster("local");
        conf.setAppName("testSortBy");
        JavaSparkContext sc=new JavaSparkContext(conf);
        JavaRDD<Integer> integerJavaRDD = sc.parallelize(Arrays.asList(5, 8, 1, 11, 20), 2);

        JavaRDD<Integer> sortByRDD=integerJavaRDD.sortBy(i->i,true,2);
        System.out.println(sortByRDD.collect());
        JavaRDD<Integer> sortByRDD2=integerJavaRDD.sortBy(
                new Function<Integer, Integer>() {

                    @Override
                    public Integer call(Integer v1) throws Exception {
                        return -v1;
                    }
                },true,3
        );
        System.out.println(sortByRDD2.collect());

    }
}
