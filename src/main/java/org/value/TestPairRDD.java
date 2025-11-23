package org.value;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.Function;
import org.apache.spark.api.java.function.PairFunction;
import org.apache.spark.sql.SparkSession;
import scala.Tuple2;

import java.util.Arrays;
import java.util.List;

public class TestPairRDD {
    public static void main(String[] args)
    {
        testRddtoPairRDD();
        testPairRDDtoRdd();

    }
    public static void main1(String[] args)
    {
        SparkConf conf =new SparkConf();
        conf.setMaster("local");
        conf.setAppName("testPairRDD");
        JavaSparkContext sc=new JavaSparkContext(conf);
        JavaRDD<Integer> integerJavaRDD = sc.parallelize(Arrays.asList(5, 8, 1, 11, 20), 2);
        JavaPairRDD<Integer,Integer> pairRDD=integerJavaRDD.mapToPair(i->new Tuple2<>(i*2,i));
        JavaPairRDD<Integer,Integer> pairRDD2=integerJavaRDD.mapToPair(new PairFunction<Integer, Integer, Integer>() {
            @Override
            public Tuple2<Integer, Integer> call(Integer integer) throws Exception {
                return new Tuple2<>(integer*3,integer);
            }
        });
        System.out.println(pairRDD.collect());
        System.out.println(pairRDD2.collect());
    }
    public static void testRddtoPairRDD()
    {
        SparkSession spark = SparkSession.builder()
                .appName("Normal to KV")
                .master("local[*]")
                .getOrCreate();

        JavaSparkContext jsc = new JavaSparkContext(spark.sparkContext());

        // 普通 RDD
        JavaRDD<String> lines = jsc.parallelize(Arrays.asList(
                "error:2023-01-01:Database connection failed",
                "info:2023-01-01:User login successful",
                "warning:2023-01-02:Memory usage high",
                "error:2023-01-02:File not found"
        ));
        JavaPairRDD<String,String> logLevelRDD=lines.mapToPair(new PairFunction<String, String, String>() {
            @Override
            public Tuple2<String, String> call(String s) throws Exception {
                String[] split = s.split(":");
                String level=split[0];
                String content=split[1]+":" +split[2];
                return new Tuple2<>(level,content);
            }
        });
        System.out.println("日志级别统计:");
        logLevelRDD.countByKey().forEach((level, count) ->
                System.out.println(level + ": " + count + " 条日志")
        );

        spark.stop();

    }
    public static void testPairRDDtoRdd()
    {
        SparkSession spark = SparkSession.builder()
                .appName("KV to Normal")
                .master("local[*]")
                .getOrCreate();

        JavaSparkContext jsc = new JavaSparkContext(spark.sparkContext());

        // 创建 KV RDD
        List<Tuple2<String, Integer>> data = Arrays.asList(
                new Tuple2<>("apple", 5),
                new Tuple2<>("banana", 3),
                new Tuple2<>("cherry", 8)
        );

        JavaPairRDD<String, Integer> fruitCountRDD = jsc.parallelizePairs(data);

        //提取所有key
        JavaRDD<String> keys=fruitCountRDD.keys();
        System.out.println(keys.collect());

        //提取所有value
        JavaRDD<Integer> values=fruitCountRDD.values();
        System.out.println(values.collect());

        //使用map转化整个元组
        JavaRDD<String> formattedRDD=fruitCountRDD.map(new Function<Tuple2<String, Integer>, String>() {
            @Override
            public String call(Tuple2<String, Integer> v1) throws Exception {
                return v1._1+":"+v1._2;
            }
        });
        System.out.println(formattedRDD.collect());
    }

}
