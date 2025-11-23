package org.value;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.VoidFunction;
import org.apache.spark.sql.SparkSession;

import java.util.Arrays;
import java.util.Iterator;
import java.util.List;

/**
 *foreach
 * 作用: 对 RDD 中的每个元素执行一个函数
 *
 * 粒度: 元素级别
 *
 * 适用场景: 简单的元素级操作，如打印、更新外部变量等
 *
 * foreachPartition
 * 作用: 对 RDD 中的每个分区执行一个函数
 *
 * 粒度: 分区级别
 *
 * 适用场景: 需要资源管理的操作，如数据库连接、文件写入等
 *
 */
public class TestForeach {
    public static void main(String[] args)
    {

        test();
    }
    public static void test()
    {
        SparkSession spark = SparkSession.builder()
                .appName("Foreach vs ForeachPartition")
                .master("local[*]")
                .getOrCreate();

        JavaSparkContext jsc = new JavaSparkContext(spark.sparkContext());

        List<Integer> data = Arrays.asList(1, 2, 3, 4, 5, 6, 7, 8, 9, 10);
        JavaRDD<Integer> rdd = jsc.parallelize(data, 3); // 3个分区

        System.out.println("=== 使用 foreach ===");
        rdd.foreach(element -> {
            System.out.println("处理元素: " + element + " [线程: " +
                    Thread.currentThread().getId() + "]");
        });

        System.out.println("\n=== 使用 foreachPartition ===");
        rdd.foreachPartition(iterator -> {
            System.out.println("开始处理分区 [线程: " + Thread.currentThread().getId() + "]");
            int count = 0;
            while (iterator.hasNext()) {
                Integer element = iterator.next();
                System.out.println("  分区内处理元素: " + element);
                count++;
            }
            System.out.println("分区处理完成，共处理 " + count + " 个元素");
        });

        spark.stop();

    }
    public static void main1(String[] args)
    {
        testForeachPartition();
        SparkConf conf =new SparkConf();
        conf.setMaster("local");
        conf.setAppName("test");
        JavaSparkContext sc =new JavaSparkContext(conf);
        JavaRDD<Integer> integerJavaRDD =sc.parallelize(Arrays.asList(1,2,3,4),4);
        //性能低，但对内存友好
        integerJavaRDD.foreach(new VoidFunction<Integer>() {
            @Override
            public void call(Integer integer) throws Exception {
                integer=integer+1;
               // System.out.println(integer);
            }
        });
        System.out.println(integerJavaRDD.collect());
        sc.stop();
    }
    public static void testForeachPartition()
    {
        SparkConf conf=new SparkConf();
        conf.setMaster("local");
        conf.setAppName("test");
        JavaSparkContext sc =new JavaSparkContext(conf);
        JavaRDD<Integer> integerJavaRDD =sc.parallelize(Arrays.asList(1,2,3,4,5,6,7,8),3);

        //多线程一起计算，分区间无序，单个分区有序
        //性能高，但对内存压力大，所有分区数据汇聚到drive端
        integerJavaRDD.foreachPartition(new VoidFunction<Iterator<Integer>>() {
            @Override
            public void call(Iterator<Integer> integerIterator) throws Exception {
                while (integerIterator.hasNext()) {
                    Integer nextNum = integerIterator.next();
                    System.out.println(nextNum);
                }
            }
        });
        sc.stop();
    }
}
