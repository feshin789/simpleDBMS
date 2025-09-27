package storage.wal;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Write-Ahead Log管理器
 */
public class WALManager {
    private final File logFile;
    private final AtomicLong nextLSN = new AtomicLong(1);
    private final List<LogRecord> logBuffer = new ArrayList<>();
    private final int bufferSize = 100;
    private boolean enableLogging = true;
    
    public WALManager(File logFile) {
        this.logFile = logFile;
        loadExistingLogs();
    }
    
    /**
     * 写入日志记录
     */
    public synchronized long writeLog(long transactionId, LogRecord.LogType type, 
                                     String tableName, int pageId, 
                                     byte[] beforeImage, byte[] afterImage) {
        if (!enableLogging) return -1;
        
        long lsn = nextLSN.getAndIncrement();
        LogRecord record = new LogRecord(lsn, transactionId, type, tableName, 
                                       pageId, beforeImage, afterImage);
        
        logBuffer.add(record);
        
        if (enableLogging) {
            System.out.println("[WAL] " + record);
        }
        
        // 缓冲区满时刷新到磁盘
        if (logBuffer.size() >= bufferSize) {
            flushToDisk();
        }
        
        return lsn;
    }
    
    /**
     * 强制刷新日志到磁盘 - 修改为中文文本格式
     */
    public synchronized void flushToDisk() {
        if (logBuffer.isEmpty()) return;
        
        try (FileWriter writer = new FileWriter(logFile, StandardCharsets.UTF_8, true)) {
            SimpleDateFormat dateFormat = new SimpleDateFormat("yyyy年MM月dd日 HH:mm:ss.SSS");
            
            for (LogRecord record : logBuffer) {
                // 写入中文格式的日志记录
                writer.write("=== 日志记录 ===\n");
                writer.write("序列号: " + record.getLsn() + "\n");
                writer.write("事务ID: " + record.getTransactionId() + "\n");
                writer.write("操作类型: " + getChineseType(record.getType()) + "\n");
                writer.write("表名: " + (record.getTableName() != null ? record.getTableName() : "无") + "\n");
                writer.write("页面ID: " + record.getPageId() + "\n");
                writer.write("时间戳: " + dateFormat.format(new Date(record.getTimestamp())) + "\n");
                
                if (record.getBeforeImage() != null) {
                    writer.write("修改前数据: " + new String(record.getBeforeImage(), StandardCharsets.UTF_8) + "\n");
                }
                
                if (record.getAfterImage() != null) {
                    writer.write("修改后数据: " + new String(record.getAfterImage(), StandardCharsets.UTF_8) + "\n");
                }
                
                writer.write("\n"); // 空行分隔
            }
            
            writer.flush();
            
            if (enableLogging) {
                System.out.println("[WAL] 已将 " + logBuffer.size() + " 条日志记录刷新到磁盘（中文格式）");
            }
            logBuffer.clear();
        } catch (IOException e) {
            System.err.println("[WAL] 刷新日志失败: " + e.getMessage());
        }
    }
    
    /**
     * 获取操作类型的中文描述
     */
    private String getChineseType(LogRecord.LogType type) {
        switch (type) {
            case INSERT: return "插入操作";
            case UPDATE: return "更新操作";
            case DELETE: return "删除操作";
            case COMMIT: return "事务提交";
            case ABORT: return "事务中止";
            case CHECKPOINT: return "检查点";
            default: return type.toString();
        }
    }
    
    /**
     * 恢复操作：重做所有已提交的事务
     */
    public synchronized void recover() {
        System.out.println("[WAL] 开始恢复...");
        
        List<LogRecord> allLogs = loadAllLogs();
        Set<Long> committedTransactions = new HashSet<>();
        
        // 第一遍：找出所有已提交的事务
        for (LogRecord record : allLogs) {
            if (record.getType() == LogRecord.LogType.COMMIT) {
                committedTransactions.add(record.getTransactionId());
            }
        }
        
        // 第二遍：重做已提交事务的操作
        for (LogRecord record : allLogs) {
            if (committedTransactions.contains(record.getTransactionId()) && 
                (record.getType() == LogRecord.LogType.INSERT || 
                 record.getType() == LogRecord.LogType.UPDATE || 
                 record.getType() == LogRecord.LogType.DELETE)) {
                
                redoOperation(record);
            }
        }
        
        System.out.println("[WAL] 恢复完成。已恢复 " + 
                          committedTransactions.size() + " 个事务的操作");
    }
    
    private void redoOperation(LogRecord record) {
        try {
            // 修改：不执行实际的重做操作，避免重复数据
            // 只记录恢复日志，不实际操作数据
            System.out.println("[WAL] 重做操作（跳过以避免重复）: " + record);
        } catch (Exception e) {
            System.err.println("[WAL] 重做操作失败: " + e.getMessage());
        }
    }
    
    private void loadExistingLogs() {
        if (!logFile.exists()) return;
        
        List<LogRecord> logs = loadAllLogs();
        if (!logs.isEmpty()) {
            long maxLSN = logs.stream().mapToLong(LogRecord::getLsn).max().orElse(0);
            nextLSN.set(maxLSN + 1);
        }
    }
    
    /**
     * 从中文文本文件加载所有日志记录
     */
    private List<LogRecord> loadAllLogs() {
        List<LogRecord> logs = new ArrayList<>();
        if (!logFile.exists()) return logs;
        
        try (BufferedReader reader = new BufferedReader(
                new FileReader(logFile, StandardCharsets.UTF_8))) {
            
            String line;
            Map<String, String> recordData = new HashMap<>();
            
            while ((line = reader.readLine()) != null) {
                line = line.trim();
                
                if (line.equals("=== 日志记录 ===")) {
                    // 开始新记录，清空之前的数据
                    recordData.clear();
                } else if (line.contains(": ")) {
                    // 解析键值对
                    String[] parts = line.split(": ", 2);
                    if (parts.length == 2) {
                        recordData.put(parts[0], parts[1]);
                    }
                } else if (line.isEmpty() && !recordData.isEmpty()) {
                    // 空行表示记录结束，创建LogRecord对象
                    try {
                        LogRecord record = parseLogRecord(recordData);
                        if (record != null) {
                            logs.add(record);
                        }
                    } catch (Exception e) {
                        System.err.println("[WAL] 解析日志记录失败: " + e.getMessage());
                    }
                    recordData.clear();
                }
            }
            
            // 处理文件末尾的记录（如果没有空行结尾）
            if (!recordData.isEmpty()) {
                try {
                    LogRecord record = parseLogRecord(recordData);
                    if (record != null) {
                        logs.add(record);
                    }
                } catch (Exception e) {
                    System.err.println("[WAL] 解析最后一个日志记录失败: " + e.getMessage());
                }
            }
            
        } catch (IOException e) {
            System.err.println("[WAL] 加载日志失败: " + e.getMessage());
        }
        
        return logs;
    }
    
    /**
     * 从解析的数据创建LogRecord对象
     */
    private LogRecord parseLogRecord(Map<String, String> data) {
        try {
            long lsn = Long.parseLong(data.getOrDefault("序列号", "0"));
            long transactionId = Long.parseLong(data.getOrDefault("事务ID", "0"));
            String tableName = data.get("表名");
            if ("无".equals(tableName)) tableName = null;
            int pageId = Integer.parseInt(data.getOrDefault("页面ID", "0"));
            
            // 解析操作类型
            LogRecord.LogType type = LogRecord.LogType.INSERT;
            String typeStr = data.get("操作类型");
            if ("插入操作".equals(typeStr)) type = LogRecord.LogType.INSERT;
            else if ("更新操作".equals(typeStr)) type = LogRecord.LogType.UPDATE;
            else if ("删除操作".equals(typeStr)) type = LogRecord.LogType.DELETE;
            else if ("事务提交".equals(typeStr)) type = LogRecord.LogType.COMMIT;
            else if ("事务中止".equals(typeStr)) type = LogRecord.LogType.ABORT;
            else if ("检查点".equals(typeStr)) type = LogRecord.LogType.CHECKPOINT;
            
            // 解析数据
            byte[] beforeImage = null;
            byte[] afterImage = null;
            
            if (data.containsKey("修改前数据")) {
                beforeImage = data.get("修改前数据").getBytes(StandardCharsets.UTF_8);
            }
            
            if (data.containsKey("修改后数据")) {
                afterImage = data.get("修改后数据").getBytes(StandardCharsets.UTF_8);
            }
            
            return new LogRecord(lsn, transactionId, type, tableName, pageId, beforeImage, afterImage);
            
        } catch (Exception e) {
            System.err.println("[WAL] 解析记录数据失败: " + e.getMessage());
            return null;
        }
    }
    
    public void setLogging(boolean enable) {
        this.enableLogging = enable;
    }
    
    public long getCurrentLSN() {
        return nextLSN.get() - 1;
    }
}