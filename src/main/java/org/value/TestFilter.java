package org.value;

import org.apache.spark.SparkConf;
import org.apache.spark.SparkContext;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.Function;
import org.apache.spark.sql.SparkSession;
import scala.Int;

import java.util.Arrays;

public class TestFilter {
    public static void main(String[] args) {
        SparkConf conf = new SparkConf().setAppName("TestFilter").setMaster("local");
        JavaSparkContext sc = new JavaSparkContext(conf);
        JavaRDD<Integer> rdd = sc.parallelize(Arrays.asList(1,2,3,4,5,6,7,8,9,10),2);
        JavaRDD<Integer> filterRDD=rdd.filter(new Function<Integer, Boolean>() {
            @Override
            public Boolean call(Integer v1) throws Exception {
                return v1%3==0;
            }
        });
        System.out.println(filterRDD.collect());
        JavaRDD<Integer>  filterRDD1=rdd.filter(num->num%2==0);



        // 改变分区
        // 合并分区
        //coalesce方法默认没有shuffle功能，数据不会北打乱重组，无法扩大分区
        //设置使用shuffle功能，可以打乱重组，扩大分区
        JavaRDD<Integer> coalesceRDD = rdd.coalesce(3,true);

        //重分区 repartition = coalesce(numPartitions, shuffle = true)
        JavaRDD<Integer> repartitionRDD = rdd.repartition(3);
        //缩小分区使用coalesce
        // 扩大分区使用repartition
        System.out.println(filterRDD1.collect());
        sc.stop();
    }
    public static void main1(String[] args){
        SparkSession spark=SparkSession.builder()
                .appName("TestRDD")
                .master("local")
                .config("spark.some.config.option","some-value")
                .enableHiveSupport()
                .getOrCreate();
        SparkContext sparkContext = spark.sparkContext();
        JavaSparkContext javaSparkContext = JavaSparkContext.fromSparkContext(sparkContext);
        JavaRDD<Integer> rdd = javaSparkContext.parallelize(Arrays.asList(1,2,3,4,5,6,7,8,9,10),2);
        JavaRDD<Integer> filterRDD=rdd.filter(num->num%2==0);
        System.out.println(filterRDD.collect());
        JavaRDD<Integer> coalesceRDD=filterRDD.coalesce(2);
        System.out.println(coalesceRDD.collect());
        JavaRDD<Integer> repartitionRDD=filterRDD.repartition(3);
    }
}
