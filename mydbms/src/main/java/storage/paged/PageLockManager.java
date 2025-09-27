package storage.paged;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.concurrent.TimeUnit;

/**
 * 页面级别锁管理器：支持页面级别的并发控制
 */
public class PageLockManager {
    
    public enum LockType {
        SHARED,    // 共享锁（读锁）
        EXCLUSIVE  // 排他锁（写锁）
    }
    
    private final ConcurrentHashMap<Integer, ReentrantReadWriteLock> pageLocks;
    private final ConcurrentHashMap<Long, ConcurrentHashMap<Integer, LockType>> transactionLocks;
    
    public PageLockManager() {
        this.pageLocks = new ConcurrentHashMap<>();
        this.transactionLocks = new ConcurrentHashMap<>();
    }
    
    /**
     * 获取页面的共享锁（读锁）
     * @param transactionId 事务ID
     * @param pageId 页面ID
     * @return 是否成功获取锁
     */
    public boolean acquireSharedLock(long transactionId, int pageId) {
        return acquireSharedLock(transactionId, pageId, 5, TimeUnit.SECONDS);
    }
    
    /**
     * 获取页面的共享锁（读锁）
     * @param transactionId 事务ID
     * @param pageId 页面ID
     * @param timeout 超时时间
     * @param unit 时间单位
     * @return 是否成功获取锁
     */
    public boolean acquireSharedLock(long transactionId, int pageId, long timeout, TimeUnit unit) {
        ReentrantReadWriteLock lock = getOrCreatePageLock(pageId);
        
        try {
            if (lock.readLock().tryLock(timeout, unit)) {
                recordLock(transactionId, pageId, LockType.SHARED);
                return true;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        return false;
    }
    
    /**
     * 获取页面的排他锁（写锁）
     * @param transactionId 事务ID
     * @param pageId 页面ID
     * @return 是否成功获取锁
     */
    public boolean acquireExclusiveLock(long transactionId, int pageId) {
        return acquireExclusiveLock(transactionId, pageId, 5, TimeUnit.SECONDS);
    }
    
    /**
     * 获取页面的排他锁（写锁）
     * @param transactionId 事务ID
     * @param pageId 页面ID
     * @param timeout 超时时间
     * @param unit 时间单位
     * @return 是否成功获取锁
     */
    public boolean acquireExclusiveLock(long transactionId, int pageId, long timeout, TimeUnit unit) {
        ReentrantReadWriteLock lock = getOrCreatePageLock(pageId);
        
        try {
            if (lock.writeLock().tryLock(timeout, unit)) {
                recordLock(transactionId, pageId, LockType.EXCLUSIVE);
                return true;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        return false;
    }
    
    /**
     * 释放事务持有的所有锁
     * @param transactionId 事务ID
     */
    public void releaseAllLocks(long transactionId) {
        ConcurrentHashMap<Integer, LockType> locks = transactionLocks.remove(transactionId);
        if (locks != null) {
            for (Integer pageId : locks.keySet()) {
                releaseLock(transactionId, pageId, locks.get(pageId));
            }
        }
    }
    
    /**
     * 释放特定页面的锁
     * @param transactionId 事务ID
     * @param pageId 页面ID
     */
    public void releaseLock(long transactionId, int pageId) {
        ConcurrentHashMap<Integer, LockType> locks = transactionLocks.get(transactionId);
        if (locks != null) {
            LockType lockType = locks.remove(pageId);
            if (lockType != null) {
                releaseLock(transactionId, pageId, lockType);
            }
        }
    }
    
    private ReentrantReadWriteLock getOrCreatePageLock(int pageId) {
        return pageLocks.computeIfAbsent(pageId, k -> new ReentrantReadWriteLock());
    }
    
    private void recordLock(long transactionId, int pageId, LockType lockType) {
        transactionLocks.computeIfAbsent(transactionId, k -> new ConcurrentHashMap<>())
                       .put(pageId, lockType);
    }
    
    private void releaseLock(long transactionId, int pageId, LockType lockType) {
        ReentrantReadWriteLock lock = pageLocks.get(pageId);
        if (lock != null) {
            switch (lockType) {
                case SHARED:
                    lock.readLock().unlock();
                    break;
                case EXCLUSIVE:
                    lock.writeLock().unlock();
                    break;
            }
        }
    }
    
    /**
     * 检查事务是否持有页面的锁
     * @param transactionId 事务ID
     * @param pageId 页面ID
     * @return 锁类型，如果没有锁则返回null
     */
    public LockType getLockType(long transactionId, int pageId) {
        ConcurrentHashMap<Integer, LockType> locks = transactionLocks.get(transactionId);
        return locks != null ? locks.get(pageId) : null;
    }
}