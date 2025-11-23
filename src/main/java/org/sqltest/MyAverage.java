package org.sqltest;

import org.apache.spark.sql.Encoder;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.expressions.Aggregator;
import org.model.User;

public class MyAverage extends Aggregator<User,Average,Double> {
    @Override
    public Average zero() {
        return new Average(0L,0L);
    }

    @Override
    public Average reduce(Average b, User a) {
        long newSum=b.getSum()+a.getAge();
        long newCount=b.getCount()+1;
        b.setSum(newSum);
        b.setCount(newCount);
        return b;
    }

    @Override
    public Average merge(Average b1, Average b2) {
        long mergeSum = b1.getSum()+b2.getSum();
        long mergeCount = b1.getCount()+b2.getCount();
        b1.setSum(mergeSum);

        b1.setCount(mergeCount);
        return b1;
    }

    @Override
    public Double finish(Average reduction) {
        return ((double)reduction.getSum())/reduction.getCount();
        }

    @Override
    public Encoder<Average> bufferEncoder() {
        return Encoders.bean(Average.class);
    }

    @Override
    public Encoder<Double> outputEncoder() {
        return Encoders.DOUBLE();
    }
}
