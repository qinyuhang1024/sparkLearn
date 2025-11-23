package org.sqltest;

import java.io.Serializable;

// 实现 Serializable 接口是 Spark 的好习惯
public class Person implements Serializable {
    private String name;
    private int age;

    // 必须有无参构造器
    public Person() {}

    public Person(String name, int age) {
        this.name = name;
        this.age = age;
    }

    // Getter 和 Setter 必须有，Spark 依靠它来分析结构
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    public int getAge() { return age; }
    public void setAge(int age) { this.age = age; }
}
