package org.value;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.sql.SparkSession;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;

/**
 * 在flatMap操作中，f函数的返回值是一个集合，并且会将每一个该集合中的元素拆分出来放到新的RDD中
 */
public class TestFlatMap {
    public static void main(String[] args) {
        testFlatMap();
    }
    public static void main1(String[] args) {
        SparkConf conf = new SparkConf();
        conf.setAppName("TestMap");
        conf.setMaster("local");
        JavaSparkContext sc=new JavaSparkContext(conf);
        List<List<String>> lists=new ArrayList<>();
        lists.add(Arrays.asList("hello","world"));
        lists.add(Arrays.asList("hello","spark"));
        JavaRDD<List<String>> rdd =sc.parallelize(lists,2);
        JavaRDD<String> rdd1=rdd.flatMap(list->list.iterator());
        JavaRDD<String> rdd2=rdd.flatMap( new FlatMapFunction<List<String>,String>(){

            @Override
            public Iterator<String> call(List<String> strings) throws Exception {
                return strings.iterator();
            }
        });
        System.out.println(rdd1.collect());
        System.out.println(rdd2.collect());
        JavaRDD<String> rdd3=sc.textFile("data/flatmap.txt");
        System.out.println(rdd3.collect());
        JavaRDD<String> rdd4=rdd3.flatMap(line->Arrays.asList(line.split(" ")).iterator());
        System.out.println(rdd4.collect());
        JavaRDD<String> rdd5 =rdd3.flatMap(new FlatMapFunction<String, String>() {
            @Override
            public Iterator<String> call(String s) throws Exception {
                String[] s1 =s.split(" ");
                return Arrays.asList(s1).iterator();
            }

        });
        rdd5.collect().forEach(System.out::println);

    }

    public static void testFlatMap()
    {
        SparkSession spark = SparkSession.builder()
                .appName("FlatMap Basic")
                .master("local[*]")
                .getOrCreate();
        JavaSparkContext jsc=new JavaSparkContext(spark.sparkContext());
        List<String> data = Arrays.asList("Hello World", "Spark Java API", "Learning Spark");
        JavaRDD<String> rdd = jsc.parallelize(data);
        JavaRDD<String> mapResult=rdd.flatMap(sentence-> Arrays.asList(sentence.split(" ")).iterator());
        JavaRDD<String> mapResult2=rdd.flatMap(new FlatMapFunction<String, String>() {
            @Override
            public Iterator<String> call(String s) throws Exception {
                return Arrays.asList(s.split(" ")).iterator();
            }
        });
        System.out.println("原始数据: " + data);
        System.out.println("Map结果: " + mapResult2.collect());
        // 输出: [[Ljava.lang.String;@1, [Ljava.lang.String;@2, ...]
    }
}
