package storage.wal;

import java.io.Serializable;
import java.text.SimpleDateFormat;
import java.util.Arrays;
import java.util.Date;

/**
 * WAL日志记录
 */
public class LogRecord implements Serializable {
    public enum LogType {
        INSERT("插入"), UPDATE("更新"), DELETE("删除"), 
        CHECKPOINT("检查点"), COMMIT("提交"), ABORT("中止");
        
        private final String chineseName;
        
        LogType(String chineseName) {
            this.chineseName = chineseName;
        }
        
        public String getChineseName() {
            return chineseName;
        }
    }
    
    private final long lsn; // Log Sequence Number
    private final long transactionId;
    private final LogType type;
    private final String tableName;
    private final int pageId;
    private final byte[] beforeImage; // 修改前的数据
    private final byte[] afterImage;  // 修改后的数据
    private final long timestamp;
    
    public LogRecord(long lsn, long transactionId, LogType type, String tableName, 
                    int pageId, byte[] beforeImage, byte[] afterImage) {
        this.lsn = lsn;
        this.transactionId = transactionId;
        this.type = type;
        this.tableName = tableName;
        this.pageId = pageId;
        this.beforeImage = beforeImage;
        this.afterImage = afterImage;
        this.timestamp = System.currentTimeMillis();
    }
    
    // Getters
    public long getLsn() { return lsn; }
    public long getTransactionId() { return transactionId; }
    public LogType getType() { return type; }
    public String getTableName() { return tableName; }
    public int getPageId() { return pageId; }
    public byte[] getBeforeImage() { return beforeImage; }
    public byte[] getAfterImage() { return afterImage; }
    public long getTimestamp() { return timestamp; }
    
    @Override
    public String toString() {
        return String.format("日志记录{序列号=%d, 事务=%d, 类型=%s, 表=%s, 页面=%d, 时间=%d}",
                           lsn, transactionId, type.getChineseName(), tableName, pageId, timestamp);
    }
    
    /**
     * 转换为中文文本格式用于文件存储
     */
    public String toChineseText() {
        SimpleDateFormat dateFormat = new SimpleDateFormat("yyyy年MM月dd日 HH:mm:ss.SSS");
        StringBuilder sb = new StringBuilder();
        
        sb.append("=== 日志记录 ===").append("\n");
        sb.append("序列号: ").append(lsn).append("\n");
        sb.append("事务ID: ").append(transactionId).append("\n");
        sb.append("操作类型: ").append(type.getChineseName()).append("\n");
        sb.append("表名: ").append(tableName != null ? tableName : "无").append("\n");
        sb.append("页面ID: ").append(pageId).append("\n");
        sb.append("时间戳: ").append(dateFormat.format(new Date(timestamp))).append("\n");
        
        if (beforeImage != null) {
            sb.append("修改前数据: ").append(new String(beforeImage)).append("\n");
        }
        
        if (afterImage != null) {
            sb.append("修改后数据: ").append(new String(afterImage)).append("\n");
        }
        
        sb.append("\n");
        return sb.toString();
    }
    
    /**
     * 从中文文本解析LogRecord（用于读取）
     */
    public static LogRecord fromChineseText(String text) {
        // 解析逻辑（简化版本）
        String[] lines = text.split("\n");
        long lsn = 0, transactionId = 0, timestamp = 0;
        int pageId = 0;
        LogType type = LogType.INSERT;
        String tableName = null;
        byte[] beforeImage = null, afterImage = null;
        
        for (String line : lines) {
            if (line.startsWith("序列号: ")) {
                lsn = Long.parseLong(line.substring(4));
            } else if (line.startsWith("事务ID: ")) {
                transactionId = Long.parseLong(line.substring(5));
            } else if (line.startsWith("操作类型: ")) {
                String typeStr = line.substring(5);
                for (LogType t : LogType.values()) {
                    if (t.getChineseName().equals(typeStr)) {
                        type = t;
                        break;
                    }
                }
            } else if (line.startsWith("表名: ")) {
                tableName = line.substring(3);
                if ("无".equals(tableName)) tableName = null;
            } else if (line.startsWith("页面ID: ")) {
                pageId = Integer.parseInt(line.substring(5));
            } else if (line.startsWith("修改前数据: ")) {
                beforeImage = line.substring(6).getBytes();
            } else if (line.startsWith("修改后数据: ")) {
                afterImage = line.substring(6).getBytes();
            }
        }
        
        LogRecord record = new LogRecord(lsn, transactionId, type, tableName, pageId, beforeImage, afterImage);
        return record;
    }
}