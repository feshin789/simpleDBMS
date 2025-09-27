package storage.paged;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.util.BitSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * 页面分配器：跟踪和管理页面的分配与释放
 */
public class PageAllocator {
    private static final int PAGE_SIZE = 4096;
    private static final int BITMAP_PAGE_SIZE = PAGE_SIZE * 8; // 一个位图页可以跟踪的页面数
    
    private final File dataFile;
    private final BitSet allocatedPages; // 页面分配位图
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private int totalPages;
    private int nextFreePage;
    
    public PageAllocator(File dataFile) throws IOException {
        this.dataFile = dataFile;
        this.allocatedPages = new BitSet();
        this.totalPages = 0;
        this.nextFreePage = 0;
        
        // 初始化时扫描现有页面
        initializeFromFile();
    }
    
    /**
     * 分配一个新页面
     * @return 分配的页面ID
     */
    public int allocatePage() throws IOException {
        lock.writeLock().lock();
        try {
            // 查找第一个空闲页面
            int pageId = allocatedPages.nextClearBit(nextFreePage);
            
            // 如果超出当前文件大小，扩展文件
            if (pageId >= totalPages) {
                extendFile(pageId + 1);
            }
            
            // 标记页面为已分配
            allocatedPages.set(pageId);
            
            // 更新下一个可能的空闲页面位置
            nextFreePage = pageId + 1;
            
            return pageId;
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    /**
     * 释放页面
     * @param pageId 要释放的页面ID
     */
    public void deallocatePage(int pageId) {
        lock.writeLock().lock();
        try {
            if (pageId >= 0 && pageId < totalPages) {
                allocatedPages.clear(pageId);
                if (pageId < nextFreePage) {
                    nextFreePage = pageId;
                }
            }
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    /**
     * 检查页面是否已分配
     */
    public boolean isPageAllocated(int pageId) {
        lock.readLock().lock();
        try {
            return pageId >= 0 && pageId < totalPages && allocatedPages.get(pageId);
        } finally {
            lock.readLock().unlock();
        }
    }
    
    /**
     * 获取总页面数
     */
    public int getTotalPages() {
        lock.readLock().lock();
        try {
            return totalPages;
        } finally {
            lock.readLock().unlock();
        }
    }
    
    /**
     * 获取已分配页面数
     */
    public int getAllocatedPageCount() {
        lock.readLock().lock();
        try {
            return allocatedPages.cardinality();
        } finally {
            lock.readLock().unlock();
        }
    }
    
    private void initializeFromFile() throws IOException {
        if (!dataFile.exists()) {
            totalPages = 0;
            return;
        }
        
        long fileSize = dataFile.length();
        totalPages = (int) ((fileSize + PAGE_SIZE - 1) / PAGE_SIZE);
        
        // 简化实现：假设所有现有页面都已分配
        // 实际实现中应该读取页面头部信息来确定分配状态
        for (int i = 0; i < totalPages; i++) {
            allocatedPages.set(i);
        }
        
        nextFreePage = totalPages;
    }
    
    private void extendFile(int newPageCount) throws IOException {
        try (RandomAccessFile raf = new RandomAccessFile(dataFile, "rw")) {
            long newSize = (long) newPageCount * PAGE_SIZE;
            raf.setLength(newSize);
            totalPages = newPageCount;
        }
    }
}