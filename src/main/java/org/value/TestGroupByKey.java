package org.value;
//import com.sun.deploy.panel.ITreeNode;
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

public class TestGroupByKey {


    public static void main(String[] args)
    {
        testGroupByKey();

    }
    public static void main1(String[] args)
    {
        SparkConf conf = new SparkConf();
        conf.setMaster("local");
        conf.setAppName("testSortBy");
        JavaSparkContext sc=new JavaSparkContext(conf);
        JavaRDD<String> integerJavaRDD = sc.parallelize(Arrays.asList("hi","hi","hello","spark" ),2);

        JavaPairRDD<String ,Integer> pairRDD=integerJavaRDD.mapToPair(new PairFunction<String, String, Integer>() {
            @Override
            public Tuple2<String, Integer> call(String s) throws Exception {
                return new Tuple2<>(s,1);
            }
        });
        System.out.println(pairRDD.collect());
        JavaPairRDD<String, Iterable<Integer>> groupByKeyRDD = pairRDD.groupByKey();

        JavaPairRDD<String,Integer> resultRdd=groupByKeyRDD.mapValues(
                new Function<Iterable<Integer>, Integer>() {
                    @Override
                    public Integer call(Iterable<Integer> v1) throws Exception {
                       Integer sum=0;
                       for(Integer i:v1)
                       {
                           sum+=i;
                       }
                       return sum;
                    }
                }
        );
        System.out.println(resultRdd.collect());
        resultRdd.collect().forEach(System.out::println);

    }
    public static void testGroupByKey()
    {
        SparkSession spark = SparkSession.builder()
                .appName("GroupByKey Example")
                .master("local[*]")
                .getOrCreate();

        JavaSparkContext jsc = new JavaSparkContext(spark.sparkContext());

        // 学生成绩数据: (学生姓名, 分数)
        List<Tuple2<String, Integer>> scores = Arrays.asList(
                new Tuple2<>("Alice", 85),
                new Tuple2<>("Bob", 90),
                new Tuple2<>("Alice", 92),
                new Tuple2<>("Charlie", 78),
                new Tuple2<>("Bob", 88),
                new Tuple2<>("Alice", 95)
        );

        JavaPairRDD<String, Integer> scoresRDD = jsc.parallelizePairs(scores);

        // 使用 groupByKey 按学生分组所有成绩
        JavaPairRDD<String, Iterable<Integer>> groupedScores = scoresRDD.groupByKey();

        System.out.println("按学生分组的成绩:");
        groupedScores.collect().forEach(tuple -> {
            System.out.println(tuple._1 + ": " + tuple._2);
        });

        spark.stop();
    }
}
