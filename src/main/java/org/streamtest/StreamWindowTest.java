package org.streamtest;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.api.java.function.Function2;
import org.apache.spark.api.java.function.PairFunction;
import org.apache.spark.streaming.Durations;
import org.apache.spark.streaming.api.java.JavaDStream;
import org.apache.spark.streaming.api.java.JavaInputDStream;
import org.apache.spark.streaming.api.java.JavaPairDStream;
import org.apache.spark.streaming.api.java.JavaStreamingContext;
import org.apache.spark.streaming.kafka010.ConsumerStrategies;
import org.apache.spark.streaming.kafka010.KafkaUtils;
import org.apache.spark.streaming.kafka010.LocationStrategies;
import scala.Int;
import scala.Tuple2;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;

public class StreamWindowTest {
    public static void main(String[] args) throws InterruptedException {
        SparkConf conf=new SparkConf();
        conf.setMaster("local");
        conf.setAppName("streamtest");
        JavaStreamingContext jsc=new JavaStreamingContext(conf, Durations.seconds(1));
        // 创建配置参数
        HashMap<String, Object> map = new HashMap<>();
        map.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,"hadoop102:9092,hadoop103:9092,hadoop104:9092");
        map.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
        map.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
        map.put(ConsumerConfig.GROUP_ID_CONFIG,"atguigu");
        map.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,"latest");
        // 需要消费的主题
        ArrayList<String> strings = new ArrayList<>();
        strings.add("topic_db");

        JavaInputDStream<ConsumerRecord<String,String >> directStream= KafkaUtils.createDirectStream(
                jsc, LocationStrategies.PreferBrokers(), ConsumerStrategies.<String,String>Subscribe(strings,map));
        JavaDStream<String> stringJavaDStream=directStream.flatMap(new FlatMapFunction<ConsumerRecord<String, String>, String>() {
            @Override
            public Iterator<String> call(ConsumerRecord<String, String> stringStringConsumerRecord) throws Exception {
                String[] split = stringStringConsumerRecord.value().split(" ");
                return Arrays.asList(split).iterator();
            }
        });

        JavaPairDStream<String,Integer> javaPairDStream=stringJavaDStream.mapToPair(
                new PairFunction<String, String, Integer>() {
                    @Override
                    public Tuple2<String, Integer> call(String s) throws Exception {
                        return new Tuple2<>(s,1);
                    }
                }
        );
        JavaPairDStream<String,Integer> javaPairDStream1 = testReduceByKeyAndWindow(javaPairDStream);
        JavaPairDStream<String,Integer> javaPairDStream2 = testWindow(javaPairDStream);
        javaPairDStream1.print();
        javaPairDStream2.print();
        jsc.start();
        jsc.awaitTermination();

    }
    public static JavaPairDStream testReduceByKeyAndWindow(JavaPairDStream<String,Integer> javaPairDStream) {
        JavaPairDStream<String,Integer> javaPairDStream1 = javaPairDStream.reduceByKeyAndWindow(
                new Function2<Integer, Integer, Integer>() {
                    @Override
                    public Integer call(Integer v1, Integer v2) throws Exception {
                        return v1 + v2;
                    }
                }, Durations.seconds(10), Durations.seconds(5)
        );
        return javaPairDStream1;
    }
    public static JavaPairDStream testWindow(JavaPairDStream<String,Integer> javaPairDStream) {

        JavaPairDStream<String, Integer> window=javaPairDStream.window(Durations.seconds(10), Durations.seconds(5));
        JavaPairDStream<String,Integer> windowReduce=window.reduceByKey(
                new Function2<Integer, Integer, Integer>() {
                    @Override
                    public Integer call(Integer v1, Integer v2) throws Exception {
                        return v1+v2;
                    }
                }
        );
        return windowReduce;
    }
}
