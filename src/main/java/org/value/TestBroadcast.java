package org.value;


import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.sql.SparkSession;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class TestBroadcast {

    public static void main(String[] args) {

    }
    public static void testBroadCast1()
    {
        SparkSession spark = SparkSession.builder()
                .appName("Broadcast Basic")
                .master("local[*]")
                .getOrCreate();

        JavaSparkContext jsc = new JavaSparkContext(spark.sparkContext());

        // 创建一个大的查找表（比如国家代码到国家名称的映射）
        Map<String, String> countryCodeMap = new HashMap<>();
        countryCodeMap.put("CN", "中国");
        countryCodeMap.put("US", "美国");
        countryCodeMap.put("JP", "日本");
        countryCodeMap.put("UK", "英国");
        countryCodeMap.put("FR", "法国");
        Broadcast<Map<String,String>> countryBroadcast=jsc.broadcast(countryCodeMap);
        List<String> countryCodes = Arrays.asList("CN", "US", "JP", "CN", "UK", "FR", "US");
        JavaRDD<String> codesRDD = jsc.parallelize(countryCodes, 3);

        // 使用广播变量进行数据转换
        JavaRDD<String> countryNamesRDD = codesRDD.map(code -> {
            // 从广播变量中获取查找表
            Map<String, String> countryMap = countryBroadcast.value();
            String countryName = countryMap.get(code);
            return code + " -> " + (countryName != null ? countryName : "未知");
        });

        System.out.println("国家代码转换结果:");
        countryNamesRDD.collect().forEach(System.out::println);

        // 不再使用时销毁广播变量
        countryBroadcast.destroy();

        spark.stop();
    }
    public static void testBroadCast2()
    {
        SparkSession spark = SparkSession.builder()
                .appName("Config Broadcast")
                .master("local[*]")
                .getOrCreate();

        JavaSparkContext jsc = new JavaSparkContext(spark.sparkContext());

        // 模拟配置信息
        Map<String, Object> config = new HashMap<>();
        config.put("threshold", 100);
        config.put("timeout", 5000);
        config.put("feature_columns", Arrays.asList("age", "salary", "score"));
        config.put("enabled", true);

        // 广播配置
        Broadcast<Map<String, Object>> configBroadcast = jsc.broadcast(config);

        // 用户数据
        List<String> userData = Arrays.asList(
                "user1,25,50000,85",
                "user2,30,60000,92",
                "user3,22,45000,78",
                "user4,35,80000,88"
        );

        JavaRDD<String> userRDD = jsc.parallelize(userData, 2);

        // 使用广播的配置处理数据
        JavaRDD<String> processedRDD = userRDD.map(record -> {
            Map<String, Object> conf = configBroadcast.value();
            int threshold = (Integer) conf.get("threshold");
            List<String> featureColumns = (List<String>) conf.get("feature_columns");
            boolean enabled = (Boolean) conf.get("enabled");

            if (!enabled) {
                return "处理被禁用: " + record;
            }

            String[] parts = record.split(",");
            int score = Integer.parseInt(parts[3]);

            if (score > threshold) {
                return "高分数用户: " + parts[0] + ", 特征: " + featureColumns;
            } else {
                return "低分数用户: " + parts[0];
            }
        });

        System.out.println("配置处理结果:");
        processedRDD.collect().forEach(System.out::println);

        spark.stop();
    }
}
