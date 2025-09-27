package storage.paged;

import storage.page.Page;
import storage.buffer.ReadAheadStrategy;
import storage.buffer.BufferManager;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;

/**
 * 增强的页文件管理器：支持预读机制
 */
public class PageFileManager {
    public static final int PAGE_SIZE = 4096;
    private static final int PAGE_HEADER_SIZE = 16; // 页头：记录页面元数据
    private static final int MAX_RECORD_SIZE = PAGE_SIZE - PAGE_HEADER_SIZE;
    
    private final File dataFile;
    private final BufferManager bufferManager;
    private final ReadAheadStrategy readAheadStrategy;
    private final boolean enableReadAhead;
    
    // 页头结构：
    // [0-3]: 页面ID (4字节)
    // [4-7]: 已使用字节数 (4字节) 
    // [8-11]: 记录数量 (4字节)
    // [12-15]: 保留字段 (4字节)
    
    public PageFileManager(File dataFile) {
        this.dataFile = dataFile;
        this.bufferManager = null;
        this.readAheadStrategy = null;
        this.enableReadAhead = false;
    }
    
    public PageFileManager(File dataFile, BufferManager bufferManager, ReadAheadStrategy readAheadStrategy) {
        this.dataFile = dataFile;
        this.bufferManager = bufferManager;
        this.readAheadStrategy = readAheadStrategy;
        this.enableReadAhead = bufferManager != null && readAheadStrategy != null;
    }

    public synchronized Page readPage(int pageId) throws IOException {
        String pageIdStr = String.valueOf(pageId);
        
        // 先检查缓冲区
        if (bufferManager != null) {
            Page cachedPage = bufferManager.get(pageIdStr);
            if (cachedPage != null) {
                triggerReadAhead(pageIdStr);
                return cachedPage;
            }
        }
        
        // 从磁盘读取
        Page page = readPageFromDisk(pageId);
        
        // 放入缓冲区
        if (bufferManager != null) {
            bufferManager.put(page);
        }
        
        // 触发预读
        triggerReadAhead(pageIdStr);
        
        return page;
    }
    
    private Page readPageFromDisk(int pageId) throws IOException {
        if (pageId < 0 || pageId >= getPageCount()) {
            throw new IOException("Invalid page ID: " + pageId);
        }
        
        try (RandomAccessFile raf = new RandomAccessFile(dataFile, "r")) {
            byte[] pageData = new byte[PAGE_SIZE];
            long offset = (long) pageId * PAGE_SIZE;
            raf.seek(offset);
            raf.readFully(pageData);
            return new Page(String.valueOf(pageId), pageData);
        }
    }
    
    // 写入页面
    public synchronized void writePage(int pageId, byte[] data) throws IOException {
        if (data.length != PAGE_SIZE) {
            throw new IOException("Invalid page size: " + data.length + ", expected: " + PAGE_SIZE);
        }
        
        try (RandomAccessFile raf = new RandomAccessFile(dataFile, "rw")) {
            long offset = (long) pageId * PAGE_SIZE;
            raf.seek(offset);
            raf.write(data);
        }
        
        // 更新缓冲区
        if (bufferManager != null) {
            bufferManager.put(new Page(String.valueOf(pageId), data));
        }
    }
    
    // 获取页面数量
    public synchronized int getPageCount() throws IOException {
        if (!dataFile.exists()) return 0;
        try (RandomAccessFile raf = new RandomAccessFile(dataFile, "r")) {
            long fileLength = raf.length();
            return (int) (fileLength / PAGE_SIZE);
        }
    }
    
    private void triggerReadAhead(String currentPageId) {
        if (!enableReadAhead) return;
        
        readAheadStrategy.recordAccess(currentPageId);
        List<String> predictedPages = readAheadStrategy.predictPages(currentPageId, 3);
        
        // 异步预读
        CompletableFuture.runAsync(() -> {
            for (String pageIdStr : predictedPages) {
                try {
                    int pageId = Integer.parseInt(pageIdStr);
                    if (pageId < getPageCount() && bufferManager.get(pageIdStr) == null) {
                        Page page = readPageFromDisk(pageId);
                        bufferManager.put(page);
                        System.out.println("[ReadAhead] Preloaded page " + pageIdStr);
                    }
                } catch (Exception e) {
                    // 预读失败不影响主流程
                }
            }
        });
    }

    // 分配新页面
    public synchronized int allocatePage() throws IOException {
        int pageId = getPageCount();
        byte[] newPage = createEmptyPage(pageId);
        writePage(pageId, newPage);
        return pageId;
    }
    
    // 创建空页面（带页头）
    private byte[] createEmptyPage(int pageId) {
        byte[] page = new byte[PAGE_SIZE];
        // 写入页头信息
        writeInt(page, 0, pageId);        // 页面ID
        writeInt(page, 4, PAGE_HEADER_SIZE); // 已使用字节数（仅页头）
        writeInt(page, 8, 0);             // 记录数量
        writeInt(page, 12, 0);            // 保留字段
        return page;
    }
    
    // 释放页面
    public synchronized void deallocatePage(int pageId) throws IOException {
        // 标记页面为空闲（实际实现中可维护空闲页面链表）
        byte[] emptyPage = createEmptyPage(pageId);
        writePage(pageId, emptyPage);
    }
    
    // 辅助方法：写入整数到字节数组
    private void writeInt(byte[] array, int offset, int value) {
        array[offset] = (byte) (value >>> 24);
        array[offset + 1] = (byte) (value >>> 16);
        array[offset + 2] = (byte) (value >>> 8);
        array[offset + 3] = (byte) value;
    }
    
    // 辅助方法：从字节数组读取整数
    private int readInt(byte[] array, int offset) {
        return ((array[offset] & 0xFF) << 24) |
               ((array[offset + 1] & 0xFF) << 16) |
               ((array[offset + 2] & 0xFF) << 8) |
               (array[offset + 3] & 0xFF);
    }

    // 在页面中添加记录
    public synchronized boolean addRecordToPage(int pageId, byte[] recordData) throws IOException {
        Page page = readPage(pageId);
        byte[] pageData = page.getData();
        
        int usedBytes = readInt(pageData, 4);
        int recordCount = readInt(pageData, 8);
        
        // 检查是否有足够空间（记录数据 + 记录长度标识）
        int requiredSpace = recordData.length + 4; // 4字节存储记录长度
        if (usedBytes + requiredSpace > PAGE_SIZE) {
            return false; // 页面空间不足
        }
        
        // 写入记录长度
        writeInt(pageData, usedBytes, recordData.length);
        // 写入记录数据
        System.arraycopy(recordData, 0, pageData, usedBytes + 4, recordData.length);
        
        // 更新页头信息
        writeInt(pageData, 4, usedBytes + requiredSpace); // 更新已使用字节数
        writeInt(pageData, 8, recordCount + 1);           // 更新记录数量
        
        // 写回页面
        writePage(pageId, pageData);
        return true;
    }
    
    // 智能添加记录（自动分配页面）
    public synchronized void appendRecord(byte[] recordData) throws IOException {
        if (recordData.length > MAX_RECORD_SIZE) {
            throw new IOException("Record too large: " + recordData.length + " > " + MAX_RECORD_SIZE);
        }
        
        int pageCount = getPageCount();
        
        // 尝试在现有页面中添加记录
        for (int pageId = 0; pageId < pageCount; pageId++) {
            if (addRecordToPage(pageId, recordData)) {
                return; // 成功添加
            }
        }
        
        // 所有现有页面都满了，分配新页面
        int newPageId = allocatePage();
        if (!addRecordToPage(newPageId, recordData)) {
            throw new IOException("Failed to add record to new page");
        }
    }
    
    // 扫描所有记录
    public synchronized List<String> scanAllLines() throws IOException {
        List<String> records = new ArrayList<>();
        int pageCount = getPageCount();
        
        for (int pageId = 0; pageId < pageCount; pageId++) {
            Page page = readPage(pageId);
            byte[] pageData = page.getData();
            
            int usedBytes = readInt(pageData, 4);
            int recordCount = readInt(pageData, 8);
            
            if (recordCount == 0) continue;
            
            int offset = PAGE_HEADER_SIZE;
            for (int i = 0; i < recordCount && offset < usedBytes; i++) {
                int recordLength = readInt(pageData, offset);
                offset += 4;
                
                if (offset + recordLength <= usedBytes) {
                    byte[] recordBytes = new byte[recordLength];
                    System.arraycopy(pageData, offset, recordBytes, 0, recordLength);
                    String record = new String(recordBytes, StandardCharsets.UTF_8).trim();
                    if (!record.isEmpty()) {
                        records.add(record);
                    }
                    offset += recordLength;
                }
            }
        }
        
        return records;
    }

    public synchronized void evictAll() {
        if (bufferManager != null) {
            bufferManager.evictAll();
        }
    }
}


