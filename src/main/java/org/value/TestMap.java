package org.value;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.api.java.function.Function;
import org.apache.spark.sql.SparkSession;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;

public class TestMap {
    public static void main(String[] args)
    {
        testMapPartitions();
        return;

    }
    public static void testMapPartitions()
    {
        SparkSession spark = SparkSession.builder()
                .appName("MapPartitions Example")
                .master("local[*]")
                .getOrCreate();

        JavaSparkContext jsc = new JavaSparkContext(spark.sparkContext());

        List<Integer> data = Arrays.asList(1, 2, 3, 4, 5, 6, 7, 8);
        JavaRDD<Integer> rdd = jsc.parallelize(data, 3); // 3个分区
        JavaRDD<Integer> partitionMax=rdd.mapPartitions(
                iterator->{
                    List<Integer> result = new ArrayList<>();
                    int max = Integer.MIN_VALUE;
                    System.out.println("=== Processing partition ===");

                    while (iterator.hasNext()) {
                        int value = iterator.next();
                        System.out.println("Processing element in partition: " + value);
                        if (value > max) {
                            max = value;
                        }
                    }

                    if (max != Integer.MIN_VALUE) {
                        result.add(max);
                    }
                    return result.iterator();
                }
        );
        System.out.println("Original: " + rdd.collect());
        System.out.println("Partition max: " + partitionMax.collect());
        JavaRDD<Integer> partitionMax1 = rdd.mapPartitions(new FlatMapFunction<Iterator<Integer>, Integer>() {
            @Override
            public Iterator<Integer> call(Iterator<Integer> integerIterator) throws Exception {
                return null;
            }
        });

        spark.stop();


    }
}
