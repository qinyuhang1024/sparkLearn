package org.sqltest;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.apache.hadoop.shaded.org.checkerframework.common.value.qual.ArrayLen;

import java.io.Serializable;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class Average implements Serializable {
    private long sum;
    private long count;
}
