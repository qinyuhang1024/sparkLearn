package org.value;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.Function;
import org.apache.spark.api.java.function.Function2;
import org.apache.spark.api.java.function.PairFunction;
import org.apache.spark.sql.SparkSession;
import scala.Int;
import scala.Tuple2;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public class TestReduceByKey {
    public static void main(String[] args){
        testReduceByKey();

    }

    public static void main1(String[] args) {
        SparkConf conf = new SparkConf();
        conf.setMaster("local");
        conf.setAppName("testSortBy");
        JavaSparkContext sc = new JavaSparkContext(conf);
        JavaRDD<String> integerJavaRDD = sc.parallelize(Arrays.asList("hi","hi","hello","spark" ),2);

        // 统计单词出现次数
        JavaPairRDD<String, Integer> pairRDD = integerJavaRDD.mapToPair(new PairFunction<String, String, Integer>() {
            @Override
            public Tuple2<String, Integer> call(String s) throws Exception {
                return new Tuple2<>(s, 1);
            }
        });

        JavaPairRDD<String,Integer> result=pairRDD.reduceByKey((v1,v2)->v1+v2);
        System.out.println(result.collect());
        JavaPairRDD<String ,Integer> result1=pairRDD.reduceByKey(
                new Function2<Integer,Integer,Integer>()
                {
                    @Override
                    public Integer call(Integer v1, Integer v2) throws Exception {
                        return v1+v2;
                    }
                }
        );
        System.out.println(result1.collect());
    }

    public static void testReduceByKey(){
        SparkSession spark = SparkSession.builder()
                .appName("Performance Comparison")
                .master("local[*]")
                .getOrCreate();

        JavaSparkContext jsc = new JavaSparkContext(spark.sparkContext());

        // 生成测试数据
        List<Tuple2<String, Integer>> testData = new ArrayList<>();
        String[] keys = {"A", "B", "C", "D", "E"};

        for (int i = 0; i < 1000; i++) {
            String key = keys[i % keys.length];
            testData.add(new Tuple2<>(key, 1));
        }

        JavaPairRDD<String, Integer> testRDD = jsc.parallelizePairs(testData, 4);

        long startTime;

        // 方法1: 使用 groupByKey + mapValues 计算总和
        startTime = System.currentTimeMillis();
        JavaPairRDD<String, Integer> result1 = testRDD
                .groupByKey()
                .mapValues(values -> {
                    int sum = 0;
                    for (int value : values) {
                        sum += value;
                    }
                    return sum;
                });
        result1.count(); // 触发计算
        long groupByTime = System.currentTimeMillis() - startTime;
        startTime = System.currentTimeMillis();
        JavaPairRDD<String, Integer> result2 = testRDD.reduceByKey(Integer::sum);
        result2.count(); // 触发计算
        long reduceByTime = System.currentTimeMillis() - startTime;

        System.out.println("groupByKey + mapValues 耗时: " + groupByTime + " ms");
        System.out.println("reduceByKey 耗时: " + reduceByTime + " ms");
        System.out.println("性能提升: " + (groupByTime - reduceByTime) + " ms");

        // 验证结果一致性
        System.out.println("\n结果验证:");
        System.out.println("groupByKey 结果: " + result1.collect());
        System.out.println("reduceByKey 结果: " + result2.collect());

        spark.stop();
    }

}
