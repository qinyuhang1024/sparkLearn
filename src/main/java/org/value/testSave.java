package org.value;

import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.storage.StorageLevel;

import java.util.Arrays;
import java.util.List;

public class testSave {
    public static void main(String[] args)
    {

    }
    public static void testCheckpoint()
    {
        SparkSession spark = SparkSession.builder()
                .appName("Checkpoint Basic")
                .master("local[*]")
                .getOrCreate();

        JavaSparkContext jsc = new JavaSparkContext(spark.sparkContext());
        jsc.setCheckpointDir("hdfs://localhost:9000/checkpoint");
        // 创建 RDD 并进行一系列转换
        List<Integer> data = Arrays.asList(1, 2, 3, 4, 5, 6, 7, 8, 9, 10);
        JavaRDD<Integer> rdd = jsc.parallelize(data);

        // 一系列转换操作（构建长血缘关系）
        JavaRDD<Integer> transformedRDD = rdd
                .map(x -> x * 2)
                .filter(x -> x > 5)
                .map(x -> x + 1)
                .filter(x -> x % 2 == 0)
                .map(x -> x * 3);

        // 对重要的中间结果设置 checkpoint
        transformedRDD.checkpoint();

        // 触发计算（checkpoint 是惰性的，需要行动操作触发）
        long count = transformedRDD.count();
        System.out.println("元素数量: " + count);

        spark.stop();


    }
    public static void testPersist()
    {
        SparkSession spark = SparkSession.builder()
                .appName("Cache Basic")
                .master("local[*]")
                .getOrCreate();

        JavaSparkContext jsc = new JavaSparkContext(spark.sparkContext());

        List<Integer> data = Arrays.asList(1, 2, 3, 4, 5, 6, 7, 8, 9, 10);
        JavaRDD<Integer> rdd = jsc.parallelize(data);

        // 创建一个计算代价高的 RDD
        JavaRDD<Integer> expensiveRDD = rdd.map(x -> {
            System.out.println("计算元素: " + x);
            // 模拟耗时计算
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
            return x * x;
        });

        // 缓存 RDD
        expensiveRDD.cache();
        expensiveRDD.persist(StorageLevel.MEMORY_ONLY());
        expensiveRDD.persist(StorageLevel.MEMORY_ONLY_SER());
        expensiveRDD.persist(StorageLevel.DISK_ONLY());
        expensiveRDD.persist(StorageLevel.MEMORY_AND_DISK());
        expensiveRDD.persist(StorageLevel.MEMORY_AND_DISK_SER());

        System.out.println("=== 第一次行动操作（会触发计算和缓存）===");
        long count1 = expensiveRDD.count();
        System.out.println("计数: " + count1);

        System.out.println("\n=== 第二次行动操作（从缓存读取）===");
        long count2 = expensiveRDD.count();
        System.out.println("计数: " + count2);

        System.out.println("\n=== 第三次行动操作（仍然从缓存读取）===");
        long count3 = expensiveRDD.count();
        System.out.println("计数: " + count3);

        // 检查缓存状态
        System.out.println("\n缓存状态: " + expensiveRDD.getStorageLevel());

        spark.stop();


    }
}
