package storage.wal;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;

/**
 * WAL日志查看工具 - 显示中文格式的日志内容
 */
public class WALViewer {
    
    public static void main(String[] args) {
        String walPath = "mydatabase/wal.log";
        if (args.length > 0) {
            walPath = args[0];
        }
        
        try {
            displayWALContents(walPath);
        } catch (Exception e) {
            System.err.println("读取WAL日志失败: " + e.getMessage());
            e.printStackTrace();
        }
    }
    
    /**
     * 显示WAL日志内容
     */
    public static void displayWALContents(String walPath) throws IOException {
        File walFile = new File(walPath);
        if (!walFile.exists()) {
            System.out.println("WAL日志文件不存在: " + walPath);
            return;
        }
        
        System.out.println("=== WAL日志内容查看器 ===");
        System.out.println("文件路径: " + walFile.getAbsolutePath());
        System.out.println("文件大小: " + walFile.length() + " 字节");
        System.out.println();
        
        try (BufferedReader reader = new BufferedReader(
                new FileReader(walFile, StandardCharsets.UTF_8))) {
            
            String line;
            int recordCount = 0;
            Map<String, Integer> typeCount = new HashMap<>();
            
            while ((line = reader.readLine()) != null) {
                System.out.println(line);
                
                // 统计记录数量
                if (line.equals("=== 日志记录 ===")) {
                    recordCount++;
                }
                
                // 统计操作类型
                if (line.startsWith("操作类型: ")) {
                    String type = line.substring(5);
                    typeCount.put(type, typeCount.getOrDefault(type, 0) + 1);
                }
            }
            
            System.out.println("\n=== 统计信息 ===");
            System.out.println("总记录数: " + recordCount);
            System.out.println("\n操作类型统计:");
            for (Map.Entry<String, Integer> entry : typeCount.entrySet()) {
                System.out.println("  " + entry.getKey() + ": " + entry.getValue() + " 条");
            }
            
        }
    }
    
    /**
     * 清空WAL日志文件
     */
    public static void clearWALLog(String walPath) throws IOException {
        File walFile = new File(walPath);
        if (walFile.exists()) {
            try (FileWriter writer = new FileWriter(walFile, StandardCharsets.UTF_8, false)) {
                writer.write("");
            }
            System.out.println("WAL日志文件已清空: " + walPath);
        } else {
            System.out.println("WAL日志文件不存在: " + walPath);
        }
    }
}