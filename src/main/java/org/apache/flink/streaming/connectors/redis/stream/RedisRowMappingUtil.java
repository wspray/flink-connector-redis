package org.apache.flink.streaming.connectors.redis.stream;

import org.apache.commons.collections.CollectionUtils;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.connectors.redis.stream.converter.RedisRowConverter;
import org.apache.flink.table.data.util.DataFormatConverters;
import org.apache.flink.types.Row;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import static org.apache.commons.lang3.ObjectUtils.isEmpty;
import static org.apache.flink.streaming.connectors.redis.stream.PlaceholderReplacer.replaceByTag;
import static org.apache.flink.streaming.connectors.redis.stream.RedisResultWrapper.resolvePathType;

public class RedisRowMappingUtil {

    private static final Logger log = LoggerFactory.getLogger(RedisRowMappingUtil.class);

    /**
     * 根据字段映射关系，将源Row的值复制到目标Row
     *
     * @param target       目标Row（会被修改）
     * @param source       源Row（只读）
     * @param fieldMapping 字段映射 Map<目标字段路径, 源字段路径>
     *                     例如：{"detail1.code": "detail2.code"}
     */
    public static void mapFields(Row target,
                                 Row source,
                                 Map<String, String> fieldMapping,
                                 Map<String, TypeInformation> targetTypeMap) {
        for (Map.Entry<String, String> entry : fieldMapping.entrySet()) {
            String targetPath = entry.getKey();
            String sourceTemplate = entry.getValue();

            // 从源Row获取值
            String value = replaceByTag(source, sourceTemplate,null);
            TypeInformation<?> typeInformation = resolvePathType(targetTypeMap, targetPath);
            Object targetValue = RedisRowConverter.dataTypeFromString(typeInformation, value);
            // 设置到目标Row
            setFieldByPath(target, targetPath, targetValue);
        }
    }

    /**
     * 将源Row的值合并到目标Row
     *
     * @param target            目标Row
     * @param source            源Row
     * @param valueOverwriteMap 字段值覆盖 Map<字段路径, 是否覆盖>
     *                          例如：{"detail1.code": "true"}
     *                          如果目标Row 在valueOverwriteMap的key的字段路径对应的值存在并 valueOverwriteMap的value为false，则不覆盖
     *                          否则，将源Row的值覆盖到目标Row的对应字段路径上
     */
    public static Row mergeRow(Row target,
                               Row source,
                               Map<String, Boolean> valueOverwriteMap) {
        if (target == null || source == null) {
            return target;
        }

        // 扁平化源 Row，获取所有字段路径和值
        Set<String> targetFieldNames = target.getFieldNames(true);
        if (CollectionUtils.isEmpty(targetFieldNames)) {
            return target;
        }

        Row row = Row.withNames();
        for (String fieldName : targetFieldNames) {
            row.setField(fieldName, target.getField(fieldName));
        }

        Map<String, Object> sourceFields = flattenRow(source);
        if (isEmpty(sourceFields)) {
            return target;
        }

        // 遍历源 Row 的所有字段，根据覆盖策略决定是否写入 target
        if (isEmpty(valueOverwriteMap)){
            // 遍历源 Row 的所有字段，根据覆盖策略决定是否写入 target
            for (Map.Entry<String, Object> entry : sourceFields.entrySet()) {
                String fieldPath = entry.getKey();
                Object sourceValue = entry.getValue();
                setFieldByPath(row, fieldPath, sourceValue);
            }
        } else {
            for (Map.Entry<String, Boolean> entry : valueOverwriteMap.entrySet()) {
                String fieldPath = entry.getKey();
                Object sourceValue = sourceFields.get(fieldPath);
                // 检查是否配置为不覆盖（false 且目标已有值）
                Boolean overwrite = valueOverwriteMap.get(fieldPath);
                Object originValue = getFieldByPath(target, fieldPath);
                if (Boolean.FALSE.equals(overwrite) && originValue != null) {
                    setFieldByPath(row, fieldPath, originValue);
                    continue;
                }

                setFieldByPath(row, fieldPath, sourceValue);
            }
        }
        return row;
    }

    /**
     * 根据路径获取字段值（支持嵌套，如 "detail2.code"）
     */
    public static Object getFieldByPath(Row row, String path) {
        try {
            if (row == null || path == null || path.isEmpty()) {
                return null;
            }

            String[] parts = path.split("\\.", 2);
            String fieldName = parts[0];

            Object field = row.getField(fieldName);

            if (parts.length == 1) {
                // 路径结束，返回当前值
                return field;
            } else {
                // 还有嵌套路径
                if (field instanceof Row) {
                    return getFieldByPath((Row) field, parts[1]);
                } else {
                    throw new IllegalArgumentException(
                            "Field '" + fieldName + "' is not a Row, cannot access path: " + path
                    );
                }
            }
        } catch (Exception e) {
            return null;
        }
    }

    /**
     * 根据路径设置字段值（支持嵌套，如 "detail1.code"）
     */
    public static void setFieldByPath(Row row, String path, Object value) {
        try {
            if (row == null || path == null || path.isEmpty()) {
                return;
            }

            String[] parts = path.split("\\.", 2);
            String fieldName = parts[0];

            if (parts.length == 1) {
                // 直接设置当前字段
                row.setField(fieldName, value);
            } else {
                // 需要进入嵌套Row
                Object field = getFieldAnyway(row, fieldName);

                Row nestedRow;

                if (field instanceof Row) {
                    // 如果已经是 Row，直接使用
                    nestedRow = (Row) field;
                } else {
                    // 如果不是 Row（包括 null 或其他类型），创建新的 Row
                    nestedRow = Row.withNames();
                    row.setField(fieldName, nestedRow);
                }

                // 递归设置子路径
                setFieldByPath(nestedRow, parts[1], value);
            }
        } catch (Exception e) {
            log.error("setFieldByPath error, path: {}, value: {}", path, value);
        }
    }

    private static Object getFieldAnyway(Row row, String fieldName) {
        try {
            return row.getField(fieldName);
        } catch (Exception e) {
            log.error("getFieldAnyway error, fieldName: {}", fieldName, e);
        }
        return null;
    }

    /**
     * 递归扁平化 Row，收集所有字段路径和值（支持嵌套结构）
     * 例如: {detail: {code: "abc", name: "test"}} -> {"detail.code": "abc", "detail.name": "test"}
     * <p>注：假设所有 Row 都是通过 Row.withNames() 创建，都有字段名
     *
     * @param row 要扁平化的 Row
     * @return Map<字段路径, 字段值>
     */
    public static Map<String, Object> flattenRow(Row row) {
        Map<String, Object> result = new HashMap<>();
        flattenRow(row, "", result);
        return result;
    }

    private static void flattenRow(Row row, String prefix, Map<String, Object> result) {
        if (row == null) {
            return;
        }

        Set<String> fieldNames = row.getFieldNames(true);

        if (fieldNames == null || fieldNames.isEmpty()) {
            return;
        }

        for (String fieldName : fieldNames) {
            Object value = row.getField(fieldName);
            String fullPath = prefix.isEmpty() ? fieldName : prefix + "." + fieldName;

            if (value instanceof Row) {
                result.put(fullPath, value);
                flattenRow((Row) value, fullPath, result);
            } else {
                result.put(fullPath, value);
            }
        }
    }
}