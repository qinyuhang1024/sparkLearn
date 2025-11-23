package org.sqltest;

import org.apache.spark.SparkConf;
import org.apache.spark.SparkContext;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoder;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.SparkSession;
import scala.Function1;

import java.io.Serializable;
import java.util.Arrays;
import java.util.Collections;

public class readTest {
    static class Person implements Serializable {
        private String name;
        private long age;

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public long getAge() {
            return age;
        }

        public void setAge(long age) {
            this.age = age;
        }
    }
    public static void main(String[] args) {
        SparkConf conf =new SparkConf();
        conf.setAppName("readTest");
        conf.setMaster("local");
        SparkSession spark=SparkSession.builder()
                .config(conf)
                .enableHiveSupport()
                .getOrCreate();


    }
    public static Dataset<Person> readJson(SparkSession spark){

        String path="data/person.json";
        Dataset<Person> personDataset=spark.read().json(path).as(Encoders.bean(Person.class));
        personDataset.show();
        return personDataset;
    }
    public static Dataset<Long> readList(SparkSession spark){
        Dataset<Long> longDataset=spark.createDataset(Arrays.asList(1L,3L,4L),Encoders.LONG());
        longDataset.show();
        Dataset<Long> longDataset1=longDataset.map((MapFunction<Long, Long>) (Long x)->x+1L,Encoders.LONG());
        longDataset1.show();
        return longDataset1;
    }
    public static Dataset<Person> readBean(SparkSession spark){
        Encoder<Person> personEncoder = Encoders.bean(Person.class);
        Person person=new Person();
        person.setName("zhangsan");
        person.setAge(20L);
        Dataset<Person> javaBeanDS = spark.createDataset(
                Collections.singletonList(person),
                personEncoder
        );
        javaBeanDS.show();
        return javaBeanDS;
    }
}
