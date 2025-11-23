package org.sqltest;

// MyStringFunctions.java
public class MyStringFunctions {

    // 静态方法：将字符串反转
    public static String reverseString(String input) {
        if (input == null) {
            return null;
        }
        return new StringBuilder(input).reverse().toString();
    }

    // 静态方法：将字符串的所有元音字母替换成 '*'
    public static String censorVowels(String input) {
        if (input == null) {
            return null;
        }
        return input.replaceAll("[aeiouAEIOU]", "*");
    }
}
