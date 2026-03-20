/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.streaming.connectors.redis.stream;

import io.lettuce.core.ScoredValue;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.typeutils.RowTypeInfo;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.connectors.redis.config.RedisValueDataStructure;
import org.apache.flink.streaming.connectors.redis.stream.converter.RedisRowConverter;
import org.apache.flink.types.Row;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.flink.streaming.connectors.redis.config.RedisOptions.FIELD;
import static org.apache.flink.streaming.connectors.redis.config.RedisOptions.KEY;
import static org.apache.flink.streaming.connectors.redis.config.RedisOptions.SCORE;
import static org.apache.flink.streaming.connectors.redis.config.RedisOptions.VALUE;

public class RedisResultWrapper {

    private static final ObjectMapper objectMapper = new ObjectMapper();

    /**
     * create row data for string.
     *
     * @param keys
     * @param value
     */
    public static Row createRowDataForString(
            Object[] keys,
            String value,
            RedisValueDataStructure redisValueDataStructure,
            Map<String, TypeInformation> dataTypes) {
        if (redisValueDataStructure == RedisValueDataStructure.column) {
            Row row = createRowDataForRow(value, dataTypes);
            row.setField(
                    KEY,
                    RedisRowConverter.dataTypeFromString(
                            Types.STRING, keys[0]));
            return row;
        }

        return createRowDataForRow(value, dataTypes);
    }

    public static Row createRowDataForString(
            String key,
            String value,
            RedisValueDataStructure redisValueDataStructure,
            Map<String, TypeInformation> dataTypes) {
        if (redisValueDataStructure == RedisValueDataStructure.column) {
            Row row = createRowDataForRow(value, dataTypes);
            row.setField(
                    KEY,
                    RedisRowConverter.dataTypeFromString(
                            Types.STRING, key));
            return row;
        }

        return createRowDataForRow(value, dataTypes);
    }

    /**
     * create row data for whole row.
     *
     * @param value
     * @return
     */
    public static Row createRowDataForRow(String value,
                                          Map<String, TypeInformation> dataTypes) {
        Row row = Row.withNames();
        row.setField(VALUE, value);
        if (dataTypes == null || dataTypes.isEmpty()) {
            return row;
        }

        Map<String, Object> jsonMap = deserializeString(value);
        boolean successDeserialize = jsonMap != null && !jsonMap.isEmpty();
        if (successDeserialize) {
            row.setField(VALUE, value); // unify typeInfo
        }

        dataTypes.forEach((key, type) -> {
            Object result = successDeserialize ? jsonMap.get(key) : null;
            row.setField(
                    key,
                    result == null ?
                            null : RedisRowConverter.dataTypeFromString(
                            type, result));
        });
        return row;
    }

    /**
     * create row data for hash.
     *
     * @param keys
     * @param value
     */
    public static Row createRowDataForHash(
            Object[] keys,
            String value,
            RedisValueDataStructure redisValueDataStructure,
            Map<String, TypeInformation> dataTypes) {
        if (redisValueDataStructure == RedisValueDataStructure.column) {
            Row row = createRowDataForRow(value, dataTypes);
            row.setField(
                    KEY,
                    RedisRowConverter.dataTypeFromString(
                            Types.STRING, keys[0]));
            row.setField(
                    FIELD,
                    RedisRowConverter.dataTypeFromString(
                            Types.STRING, keys[1]));
            return row;
        }

        return createRowDataForRow(value, dataTypes);
    }

    public static List<Row> createRowDataForHashAll(
            Object[] keys,
            Map<String, String> map,
            RedisValueDataStructure redisValueDataStructure,
            Map<String, TypeInformation> dataTypes) {
        List<Row> list = new ArrayList<>();

        if (redisValueDataStructure == RedisValueDataStructure.column) {
            map.forEach((field, value) -> {
                Row row = createRowDataForRow(value, dataTypes);
                row.setField(
                        KEY,
                        RedisRowConverter.dataTypeFromString(
                                Types.STRING, keys[0]));
                row.setField(
                        FIELD,
                        RedisRowConverter.dataTypeFromString(
                                Types.STRING, field));
                list.add(row);
            });
            return list;
        }

        Collection<String> values = map.values();
        for (String value : values) {
            Row row = createRowDataForRow(value, dataTypes);
            list.add(row);
        }
        return list;
    }

    public static Row createRowDataForSortedSet(
            Object[] keys,
            Double value,
            RedisValueDataStructure redisValueDataStructure) {
        Row row = Row.withNames();
        if (redisValueDataStructure == RedisValueDataStructure.column) {
            row.setField(
                    KEY,
                    RedisRowConverter.dataTypeFromString(
                            Types.STRING, keys[0]));
            row.setField(
                    VALUE,
                    RedisRowConverter.dataTypeFromString(
                            Types.STRING, keys[1]));

            row.setField(SCORE, value);
        } else {
            row.setField(VALUE, value);
        }
        return row;
    }

    public static Row createRowDataForSortedSet(
            Object[] keys,
            ScoredValue<String> scoredValue,
            RedisValueDataStructure redisValueDataStructure,
            Map<String, TypeInformation> dataTypes) {
        if (redisValueDataStructure == RedisValueDataStructure.column) {
            Row row = createRowDataForRow(scoredValue.getValue(), dataTypes);
            row.setField(
                    KEY,
                    RedisRowConverter.dataTypeFromString(
                            Types.STRING, keys[0]));
            row.setField(
                    SCORE,
                    RedisRowConverter.dataTypeFromString(
                            Types.DOUBLE, scoredValue.getScore()));
            return row;
        }

        return createRowDataForRow(scoredValue.getValue(), dataTypes);
    }

    public static String serializeObject(Object object) {
        try {
            return objectMapper.writeValueAsString(object);
        } catch (Exception e) {
            // ignore
        }
        return String.valueOf(object);
    }

    public static Map<String, Object> deserializeString(String str) {
        try {
            return objectMapper.readValue(str, Map.class);
        } catch (Exception e) {
            // ignore
        }
        return null;
    }


    /**
     * 根据 dataTypes 创建空 Row（支持嵌套 RowTypeInfo）
     * 兼容旧版本，无默认值
     */
    public static Row createEmptyRow(Map<String, TypeInformation> dataTypes) {
        return createEmptyRow(dataTypes, Collections.emptyMap());
    }

    /**
     * 根据 dataTypes 创建 Row，支持默认值（支持嵌套 RowTypeInfo）
     *
     * @param dataTypes 字段类型信息
     * @param defaultValueMap 默认值映射，支持点号分隔的嵌套路径（如 "detail.info"）。
     *                   如果 TypeInformation 是 int，"1" 会被自动转换为整数 1
     */
    public static Row createEmptyRow(Map<String, TypeInformation> dataTypes,
                                     Map<String, String> defaultValueMap) {
        if (dataTypes == null) {
            return Row.withNames();
        }
        if (defaultValueMap == null) {
            defaultValueMap = Collections.emptyMap();
        }

        Row row = Row.withNames();

        for (Map.Entry<String, TypeInformation> entry : dataTypes.entrySet()) {
            String fieldName = entry.getKey();
            TypeInformation<?> typeInfo = entry.getValue();

            // 递归创建字段值，处理默认值和嵌套
            Object value = createValueWithDefault(typeInfo, fieldName, defaultValueMap);
            row.setField(fieldName, value);
        }

        return row;
    }

    /**
     * 递归创建字段值，支持嵌套 RowTypeInfo 和默认值
     *
     * @param typeInfo 类型信息
     * @param fieldName 当前字段名（用于匹配 defaultMap 中的 key）
     * @param defaultMap 当前层级的默认值映射
     */
    private static Object createValueWithDefault(TypeInformation<?> typeInfo,
                                                 String fieldName,
                                                 Map<String, String> defaultMap) {
        // 情况1：精确匹配且基本类型 - 直接转换默认值
        if (defaultMap.containsKey(fieldName) && !(typeInfo instanceof RowTypeInfo)) {
            String defaultValue = defaultMap.get(fieldName);
            return RedisRowConverter.dataTypeFromString(typeInfo, defaultValue);
        }

        // 情况2：嵌套 Row 类型 - 递归处理子字段
        if (typeInfo instanceof RowTypeInfo) {
            RowTypeInfo rowTypeInfo = (RowTypeInfo) typeInfo;
            Row nestedRow = Row.withNames();

            String[] fieldNames = rowTypeInfo.getFieldNames();
            TypeInformation<?>[] fieldTypes = rowTypeInfo.getFieldTypes();

            // 提取属于当前嵌套 Row 的默认值（以 "fieldName." 开头的 key）
            Map<String, String> nestedDefaultMap = new HashMap<>();
            String prefix = fieldName + ".";

            for (Map.Entry<String, String> entry : defaultMap.entrySet()) {
                String key = entry.getKey();
                if (key.startsWith(prefix)) {
                    // 去掉前缀，将剩余部分传递给下一层
                    // 例如 "detail.info" -> "info"
                    String nestedKey = key.substring(prefix.length());
                    nestedDefaultMap.put(nestedKey, entry.getValue());
                }
            }

            // 递归创建每个子字段
            for (int i = 0; i < fieldNames.length; i++) {
                Object nestedValue = createValueWithDefault(
                        fieldTypes[i],
                        fieldNames[i],
                        nestedDefaultMap
                );
                nestedRow.setField(fieldNames[i], nestedValue);
            }

            return nestedRow;
        }

        // 情况3：基本类型且无默认值，返回 null
        return null;
    }


    /**
     * 从 targetTypeMap 中解析路径对应的 TypeInformation
     *
     * @param targetTypeMap 类型映射表 (从 JSON 反序列化而来)
     * @param path          路径字符串，如 "detail.count", "detail.info.addr.information"
     * @return 路径对应的 TypeInformation
     * @throws IllegalArgumentException 如果路径无效或类型不匹配
     */
    public static TypeInformation<?> resolvePathType(Map<String, TypeInformation> targetTypeMap,
                                                     String path) {

        if (path == null || path.isEmpty()) {
            throw new IllegalArgumentException("Path cannot be null or empty");
        }

        String[] parts = path.split("\\.");
        if (parts.length == 0) {
            throw new IllegalArgumentException("Invalid path: " + path);
        }

        // 获取根类型
        TypeInformation<?> currentType = targetTypeMap.get(parts[0]);
        if (currentType == null) {
            throw new IllegalArgumentException(
                    "Root field not found in targetTypeMap: " + parts[0]);
        }

        // 遍历路径的剩余部分
        for (int i = 1; i < parts.length; i++) {
            String fieldName = parts[i];

            if (!(currentType instanceof RowTypeInfo)) {
                throw new IllegalArgumentException(
                        String.format("Cannot access field '%s' on non-Row type: %s at path segment %d",
                                fieldName, currentType.getTypeClass().getName(), i));
            }

            RowTypeInfo rowType = (RowTypeInfo) currentType;
            currentType = getFieldType(rowType, fieldName);
        }

        return currentType;
    }

    /**
     * 从 RowTypeInfo 中获取指定字段的类型
     */
    private static TypeInformation<?> getFieldType(RowTypeInfo rowType, String fieldName) {
        String[] fieldNames = rowType.getFieldNames();
        TypeInformation<?>[] fieldTypes = rowType.getFieldTypes();

        for (int i = 0; i < fieldNames.length; i++) {
            if (fieldNames[i].equals(fieldName)) {
                return fieldTypes[i];
            }
        }

        throw new IllegalArgumentException(
                String.format("Field '%s' not found in RowTypeInfo. Available fields: %s",
                        fieldName, Arrays.toString(fieldNames)));
    }
}
